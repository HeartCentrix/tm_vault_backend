# Diagnosing rejected Teams attachment links

[December 15 report, section 4](backup-recovery-1216.md) · [Teams partial results](teams-partial-reasons.md)

Search worker warnings for `chat_capture_failure`, including `rejection_rule` and the final
provider status. A link can fail a local destination check while still identifying
a file in Graph. A local rejection on its own says nothing about Microsoft's access
decision. A single attachment can appear on multiple observation passes.

## Graph endpoints in Teams messages

A reference can already identify a Graph file. On `f5379222`, the catalogue, single and batch
readers all prefixed ordinary web links correctly with `u!`. They also encoded an entire Graph
file endpoint as if it were a web link. In a dev chat, two such requests returned HTTP 403
`accessDenied` and the catalogue attached `host_not_allowed` to the failures. The same app
could read both files by their original Graph paths.

```mermaid
flowchart TB
  subgraph B["Before · f5379222"]
    A["Graph file URL in contentUrl"] --> S["Encode entire endpoint as another share"]
    S --> D["403 and a host rejection diagnostic"]
    D --> C["Legacy worker could persist a miss across backups"]
    L["Document anchor on alternate webUrl"] --> R["Local fragment rejection"]
  end
  subgraph F["Implemented"]
    M["Teams attachment reference"] --> K{"Recognized Graph v1.0 file route?"}
    K -->|Yes| P["Rebuild the file metadata path on the fixed Graph host"]
    K -->|No| W["Check web reference and encode once without the document anchor"]
    W --> I["Check returned identity"]
    P --> I
    I -->|Match| V["Download and verify before publishing"]
    I -->|Mismatch| U["Keep gap and allow another attempt"]
    V -->|Rejected destination| T["Check alternate Graph content for the same version"]
    T -->|Verified| H["Persist bytes and reconcile"]
    V -->|Verified| H
    C -. "On upgrade" .-> M
  end
```

[Graph sharing IDs](https://learn.microsoft.com/en-us/graph/api/shares-get?view=graph-rest-1.0)
encode the original UTF-8 URL with unpadded base64url. Preserve percent escapes and the web
query. An HTTPS Graph v1.0 [drive item](https://learn.microsoft.com/en-us/graph/api/driveitem-get?view=graph-rest-1.0)
or share endpoint uses its own metadata route. Rebuild only recognized segments, discard
caller-supplied Graph query options and never execute an arbitrary message URL. Drive, user,
group and site routes support item IDs and root-relative paths. An encoded URL share can
also supply the existing library recovery path. A failed alternate cannot establish a second
denial by repeating the same drive request.

A web reference is distinct from a network destination. Keep the strict download checks and
drop the bearer token on approved storage redirects. A refused drive redirect can try a
version-checked [share download](https://learn.microsoft.com/en-us/graph/api/driveitem-get-content?view=graph-rest-1.0).
The original file identity, eTag and size must still match. An unresolved file stays visible.

The legacy worker ignores old negative `chat_url_cache` rows on both lookup paths. Successful
reads replace those rows without a schema change. Failed references deduplicate within a
snapshot. The separate Graph client remembers only 403, 404 and 410 for up to 60 seconds
per client and app. A 400, 401 or 423 cannot poison the next lookup. Existing restore
points stay immutable. Use a fresh full chat observation to recheck previously published
exclusions that an unchanged incremental could inherit.

### December 16 verification

A scoped dev run used one synthetic group chat, live app-only Graph reads, the backup
worker, disposable PostgreSQL and SeaweedFS. Two distinct files were each attached twice,
once by SharePoint URL and once by Graph path. The Teams message API returned the four
original URLs unchanged. On the same four references the previous resolver retrieved
two and the updated resolver retrieved four. Both copies of each file matched the
independent source SHA-256, including the restore worker's ZIP entries.

| Worker phase | Elapsed | Visible messages | File references restored | Missing bytes or exclusions |
| --- | ---: | ---: | ---: | ---: |
| Full | 6.9 s | 4 | 2 of 2 | 0 |
| Changed incremental | 5.8 s | 6 | 4 of 4 | 0 |
| Unchanged incremental | 2.0 s | 6 | 4 of 4 | 0 |

All three snapshots completed and advanced the cursor. The final repeat added zero bytes.
The test restricted chat discovery to this synthetic group. These times measure correctness
on a small fixture and cannot establish customer throughput.

- In a controlled read of one file, each of the three resolvers went from 6 of 11 forms to
  11 of 11. All 17 forms in the expanded matrix resolved on the updated build. The catalogue
  verified the file hash for each form. The single and batch readers checked drive and item IDs.
- In Graph batch tests, escaping the `!` in a drive ID as `%21` on a root-relative path returned
  HTTP 200 with the root folder. Keeping the literal `!` returned the requested file.
  A folder or a different filename cannot pass the path check.
- A controlled alternate download with a `#page=4` web reference previously stopped with
  `untrustedTarget`. The corrected route recovered 379,768 bytes. Teams app-only import
  refused this form and the extensionless `/content` form, so those checks used constructed
  references against live files.
- A separate replay used eight references per profile across six dev profiles. All 48
  referenced the expected stored objects. Six source files totaled 1,304,566 bytes.
  Independent SeaweedFS reads matched and the repeats uploaded zero bytes.
- A PostgreSQL upgrade test reproduced a historical miss suppressing every Graph call.
  After the change, a failed retry followed by a successful capture populated the cache
  and a third snapshot reused the recovered bytes.

Removing `u!` deliberately produced a 400 control. The three production encoders on the
comparison build already supplied it. The old customer logs omit the rejected host, rule,
request stage and URL fingerprint. The dev reproduction cannot attribute a particular
historical 400, 403 or local rejection to this defect.

## Attachment failures with HTTP 400 or 404

### What the December 15 evidence establishes

| HTTP response | Reported observations | Overlapping worker observations in both collections |
| --- | ---: | ---: |
| 400 | 328 | 202 with `invalidRequest` |
| 404 | 587 | 72 with `itemNotFound` and 62 without a provider code |

Both collections contain the same counts per profile in `event_counts.json` under
`pods_1.issues`. Filter for `phase=CHAT_ATTACHMENT` before grouping by status and code.
Do not add the collections or interpret observations as unique files. A single link
can be checked in more than one pass. Neither collection associates these counts
with the original reference and outgoing request path. Replaying status counts
can check classification but cannot establish which files were recoverable.

### Reproduced behavior and correction

On `549c224e`, a failed share lookup could lead to a request for
`Forms/AllItems.aspx` as the file. Graph returned a real 404 for that request
while the file was readable by ID. Other viewers lost their document selector.
A direct Graph lookup by SharePoint GUID could return HTTP 200 and still fail
the local comparison against the canonical drive item ID.

```mermaid
flowchart TD
  subgraph Before["Before · 549c224e"]
    A["Share fails"] --> B["Treat viewer path as a file or stop"]
    B --> C["Wrong 404 or unresolved file"]
    D["SharePoint GUID"] --> E["Compare against canonical drive item ID and reject"]
    F["Site or drive list returns 404"] --> G["Cache status alone and lose provider details"]
  end
  subgraph After["Implemented"]
    H["Share fails without a provider wait"] --> I{"Recognized library or viewer?"}
    I -->|File path| J["Decode selector once and encode each path segment"]
    I -->|Office document GUID| K["Look up the GUID in libraries of the same site"]
    J --> L{"Does the file match?"}
    J -->|Eligible failure| M["Check bounded parent listing"]
    M --> L
    K --> L
    L -->|Yes| N["Read, verify and persist file bytes"]
    I -->|Ambiguous selector| O["Try a previously verified ID scoped to this attachment"]
    K -->|Drive listing failed| O
    O -->|Verified| N
    O -->|Still inconclusive| P["Keep gap visible"]
  end
```

- The default catalogue and legacy readers reuse the failed share response.
  Legacy batch recovery processes up to four references at a time. A successful
  ordinary share lookup needs no additional request.
- For `AllItems.aspx`, `onedrive.aspx` and `/my`, parse one server-relative
  `id` under the original site or library where specified. Reject ambiguous
  selectors and out-of-scope paths. Encode [path segments](https://learn.microsoft.com/en-us/graph/onedrive-addressing-driveitems)
  once. Verify the owning drive, file facet and filename. Never download the page.
- For `Doc.aspx?sourcedoc=…` and [drive item references by GUID](https://learn.microsoft.com/en-us/graph/api/driveitem-get?view=graph-rest-1.0),
  request the linked list item's SharePoint identifiers. Compare the GUID
  before using the canonical ID. The viewer's filename can be stale.
- Preserve the original Graph error code and request ID across cached site
  failures. An unreadable viewer selector or a failed drive listing cannot prove
  file deletion. An unresolved lookup can log `lookup_stage` and `lookup_status`
  without the URL. A short sharing host such as `1drv.ms` cannot establish
  that a document belongs to another tenant.

### December 16 path verification

The test used a file read independently by ID in the dev tenant. The initial share
failure was injected for the two fallback rows. Subsequent Graph lookups and file
downloads were live. Success required the correct drive, item and matching SHA-256.

| Controlled cases | Before | After |
| --- | ---: | ---: |
| Ten link forms, no injected failure | 9/10 | 10/10 |
| Eight web or share forms after 400 | 3/8 | 8/8 |
| Same eight after 404 | 3/8 | 8/8 |
| Four Graph-returned OneDrive and SharePoint URLs, each normal and after 400 and 404 | 10/12 | 12/12 |

The last row includes a real Office viewer link. Its normal share lookup succeeded
on both builds. The two failures appeared when the first route was unavailable.
A separate test of the legacy single and batch readers recovered four forms under
each injected status in both readers, with all 16 file hashes matching.

A separate read-only sample used 20 untouched Graph-returned links across six
dev profiles. Sixteen OneDrive files and four SharePoint files totaled 16,661,355
bytes. All matched independent reads by ID. Five optional sample-directory probes
returned 404. Listing each parent independently by ID confirmed that the optional
directory was absent. These probes are separate from the file counts.

A worker check used six messages in one existing synthetic Teams chat. The harness
supplied viewer forms for two of its four references and injected a share 400
and 404. Graph served the source data. The full and two unchanged incremental
snapshots each exposed all four attachments, advanced the cursor and had zero
exclusions. Every SeaweedFS object and restore ZIP entry matched its source hash.
The full took 7.0 s and the repeats took 2.4 s and 2.1 s. Both repeats added
zero bytes.

A second check used two synthetic message references per dev profile. The Office
share returned a controlled 400. The library share and direct path returned
controlled 404s. Real Graph GUID lookups and parent listings recovered all 12
references across six profiles. Six distinct files totaled 1,304,566 bytes.
All stored hashes matched and rechecking the same references wrote zero new bytes.

A separate, fully mocked transport checked 915 synthetic references. It injected
328 share 400s and 587 share 404s across five URL forms. The fixture removed
every eleventh file starting at index zero. It verified the raw outgoing paths,
decoded share tokens and returned bytes. All 831 readable files matched. Of the
84 absent files, 78 had evidence of absence and six had inconclusive results.
None of the 84 counted as a downloaded file. The fixture sets the number of
readable files. These results cannot establish a customer recovery percentage
or a tenant-wide throughput rate.

## Tracing an attachment request

The worker now records the original sanitized attachment reference and the request
that reached the HTTP client. Search for `chat_reference_trace`. Group by
`snapshot` and `trace_id`, then sort by `seq`. Repeated observations can have the
same attachment ID. A batch can collapse multiple messages that share a single URL.
The recorded attachment is the first caller for that request.

```mermaid
flowchart TD
  subgraph Before["Before this change"]
    A[Share fails] --> B[Fallback may look for download.aspx as a document]
    B --> C[Final error lacks the link and the request sequence]
  end
  subgraph Current["Implemented in the backup worker"]
    D[Teams file reference] --> E[Request Graph metadata]
    E -->|First attempt succeeds| F[Normal file checks]
    E -->|HTTP failure| G[Record sanitized source, actual path and request ID]
    G --> H{Available recovery route?}
    H -->|UniqueId| I[Check document GUID across the site's libraries]
    H -->|SourceUrl| J[Resolve the same site's file path through Graph]
    H -->|Other| K[Apply existing identity and retry checks]
    I --> L[Log follow-up responses and check file identity]
    J --> L
    K --> L
    L -->|Match| F
    L -->|No match| M[Record proven exclusion or unresolved gap]
    F --> N[Persist and reconcile the snapshot]
    M --> N
    G -.-> O[Worker logs]
    L -.-> O
    M -.-> O
    O --> P[Read-only pilot collector]
    P --> Q[teams_worker.json]
  end
```

| Field | How to use it |
| --- | --- |
| `source_url`, `source_sha256` | Compare the original reference before rewriting with the request. The fingerprint covers the original string. A local rejection without a response keeps the fingerprint and rule alone. |
| `host`, `path`, `path_sha256` | Inspect the actual HTTP path without the query, or the relative Graph batch subrequest. The fingerprint covers the path before redaction. |
| `share_input`, `share_input_sha256` | Compare the decoded input to an encoded URL share with the original. A changed hash can reflect removal of an anchor. |
| `status`, `code`, `request_id`, `retry_after` | Locate provider replies. Some responses lack these fields. Streaming errors can have a status before the error code is available. |
| `stage` | Distinguish rejection, metadata, download, resume and legacy prefetch. A resolved observation still needs successful publication. A metadata-only outcome retains no file bytes. |

The trace starts at the first error or rejection. Normal successes produce no trace.
A cached result has no new request. A failure outside an attachment, such as chat
enumeration, can have a snapshot and path without a source URL. The worker also ties
retry waits, pacing, change detection failures, source movement and publication results
to the snapshot. These events never advance a cursor or reclassify a backup.

Keep worker logs and ZIPs confidential. Site, user, folder and file names can be visible.
The trace hides opaque share codes, credentials, signatures, URL fragments and arbitrary query
data. It can retain file selectors such as `id`, `sourcedoc`, `UniqueId` and `SourceUrl`.
Unrecognized, malformed or oversized values can be omitted, redacted or truncated.
No step opens a web URL found in the chat. A nested download selector must identify a
path on the same host within the viewer scope. The GUID route verifies the returned
file in the site's own libraries. Ambiguous or conflicting identifiers are rejected.

Download the [pilot diagnostic ZIP](https://github.com/HeartCentrix/tm_vault_backend/raw/refs/heads/feature/tmvault-diagnostics/TMvault-collect-4-8.zip)
again and check for `TM-1216-TEAMS` at startup. Use the existing PostgreSQL login and
Kubernetes context from the TM Vault admin terminal.

```sh
python3 -I TMvault-collect-4-8.zip
```

Check `teams_worker.json` for `requests`, `events`, `scope`, `refresh` and `flags`.
The collector uses exact verified pilot snapshots, including the latest 128 per
matched resource since December 13. It masks paths when `--mask-hosts` or
`--mask-folder-paths` is supplied. A 32 MiB Teams event budget, unavailable logs,
retention or a running request can leave gaps. Collect soon after a new run on
updated workers. A ZIP cannot recreate paths that old workers never recorded.

### December 16 trace and recovery checks

| Check | Observation |
| --- | --- |
| Existing sharing links returned by Graph on six seeded dev files | Two `/:t:/r/`, two `/:b:/r/`, one `/:u:/r/` and one `/:i:/r/` matched their independent SHA-256 values. |
| Three constructed `download.aspx` forms for one seeded file | All three worked normally. After a controlled initial 400 or 404, recovery went from 0/6 to 6/6. Each verified download contained 379,768 bytes. |
| Legacy single and batch lookups for the three download forms | Each reader recovered all three forms after both injected statuses. All 12 hashes matched. |
| Deliberately absent file in the seeded folder | Unmodified live Graph returned 403 on the share and 404 on the library item. Both paths and both request IDs were recorded. |
| Worker with two controlled first replies per observation | Four traces contained two 400s, two 404s, ten subsequent real 200s and four resolved outcomes. The full and two unchanged incrementals took 7.1, 1.9 and 2.0 seconds. Four restored attachments matched the source in each snapshot. |
| Collector replay of the reported status counts | With duplicate inputs, 915 simulated traces produced 5,490 distinct records. All 328 synthetic 400s and 587 synthetic 404s were retained. |
| Collector under PostgreSQL lock contention | A restricted test login, simulated Kubernetes logs for 20 workers plus a previous container and denied Loki access produced 24/24 correlated request records. The collector paused nonessential SQL, reported pressure and retained worker evidence. |
| Remaining live gaps | Short `1drv.ms` links, opaque `/:w:/s/` and `/:x:/g/` links, legacy `guestaccess.aspx` and cross-tenant references have controlled coverage only. |

The download cases used `UniqueId` and relative and absolute `SourceUrl` values.
The worker test used six messages in one synthetic chat, a disposable PostgreSQL
database, SeaweedFS and the restore ZIP. Only the initial share errors were injected
for the fallback checks. The missing-file probe used a separate real Graph request.
None of these tests identifies the original TM references or measures a tenant-wide rate.

## What changed

```mermaid
flowchart TD
  subgraph Previous["Before Graph recovery"]
    A["Rejected reference or file destination"] --> B["Stop that file and report a gap"]
  end
  subgraph Current["Implemented recovery"]
    M["Teams message"] --> L["Keep sanitized reference when possible"]
    L --> Q{"Usable file reference?"}
    Q -->|Yes| G["Resolve a Graph file path or encode a web share"]
    G -->|Supported path after share failure| P["Graph site and library path"]
    Q -->|No| ID{"Previously captured ID for this exact attachment?"}
    G -->|Unresolved share| ID
    P -->|Rejected share and path| B["Check parent listing when applicable"]
    B -->|Found| F
    B -->|Unresolved| ID
    P -->|Other unresolved path| ID
    ID -->|Yes| R["Read current drive item by ID"]
    G -->|File| F["Verify drive and item identity"]
    P -->|File| F
    R -->|File| F
    F --> D["Open approved storage stream"]
    D -->|Missing, rejected or expired URL| C["Request Graph content by ID"]
    D -->|Opened| V["Check bytes and version, persist and reconcile"]
    C -->|Validated stream| V
    C -->|Eligible rejection| A2["Verify share and request content"]
    A2 -->|Verified| V
    A2 -->|Unavailable| E{"Final evidence"}
    C -->|Other failure| E
    ID -->|No| E
    R -->|Unavailable| E
    E -->|Confirmed unavailable or external web card| U["Keep metadata and unavailable marker"]
    E -->|Unresolved required file| H["Preserve message, report gap and retry later"]
  end
```

A nonstandard HTTP or HTTPS reference is data for the [Graph sharing API](https://learn.microsoft.com/en-us/graph/api/shares-get?view=graph-rest-1.0).
The worker removes user information and recognized authentication parameters from
nonstandard references. It never opens an arbitrary reference directly. An invalid
port, missing host or unparseable reference can still use an earlier drive and item
ID. That lookup requires the same tenant, chat, parent message and attachment.

For a missing or rejected download destination, a 400 `invalidRequest`, or a storage response of 401, 403,
404 or 410, the worker can request [drive item content](https://learn.microsoft.com/en-us/graph/api/driveitem-get-content?view=graph-rest-1.0)
before handing any bytes to the consumer. Malware refusals remain terminal. The
authenticated request can take a 302 to an approved storage URL. It drops the
Graph authorization header before following that redirect. Redirect limits,
throttling, size checks, version checks and verified range resume still apply.

An ordinary external web card requires a Graph response of 400 `invalidRequest`,
403 `accessDenied` or 404 before metadata-only settlement. This exception does
not apply to a denied Microsoft storage file. Local failure without a usable
reference or known ID remains unresolved. Unknown permissions, temporary provider
failures and unfinished writes cannot certify complete file capture.

## When a chat completes with source exclusions

The chat status describes whether TM Vault reconciled the messages and accounted for
their children. An excluded attachment has a reference and a reason. Its file bytes
are missing. The reference may expire or require different access. Neither a
single [HTTP error](https://learn.microsoft.com/en-us/graph/errors) nor a failed
local check establishes what the app registration can read.

```mermaid
flowchart TD
  subgraph Before["Previous behavior"]
    X["Share and library path refused"] --> Y["Try a saved ID or leave a gap"]
    Z["Unavailable attachment"] --> W["Generic placeholder without a link"]
  end
  subgraph Now["Implemented for new captures"]
    A["Eligible share and file path failures"] --> B["Read the parent folder under the same drive"]
    B -->|Matching file| C["Read the file and verify its version"]
    B -->|Absent from all pages| D["Try any scoped prior ID"]
    B -->|Incomplete listing| G["Attempt prior ID, otherwise keep gap"]
    D -->|Readable| C
    D -->|No prior ID| E["Record not_listed with a safe link"]
    C -->|Drive content refused or missing| F["Check share identity, size and version"]
    F -->|Match| H["Read share content and check again at EOF"]
    H -->|Verified bytes| I["Persist the file"]
    H -->|Both Graph downloads explicitly denied this app| J["Record app_content_denied with a safe link"]
    E --> K["Publish metadata, count exclusion and render the link"]
    J --> K
    K --> L["Chat can complete after reconciliation"]
  end
```

| Observation | Decision |
| --- | --- |
| A share fails with 400, 403 or 404 | Try the matching site and library path when available. A single rejection remains inconclusive. |
| Both lookups return eligible 400, 403 or 404 responses | A [folder listing](https://learn.microsoft.com/en-us/graph/api/driveitem-list-children?view=graph-rest-1.0) can locate the file. Follow up to five pages, requesting 200 entries each. A missing name is evidence only after the last page. A continuation at the limit leaves an unresolved gap. A confirmed missing path keeps its 404. |
| Invalid or expired download URL | Try authenticated drive content. For an eligible 400, 403 or 404 and a versioned file, also check the [share content endpoint](https://learn.microsoft.com/en-us/graph/api/driveitem-get-content?view=graph-rest-1.0). Match drive, item, size and eTag before and after the stream. |
| Two authenticated Graph content endpoints return 403 `accessDenied` for matching metadata | Record the app's denial at capture time. Another identity or a policy change might allow access. A denial at a redirected storage host is insufficient. |
| A definitive 404 or 410 after recovery checks | Retain unavailable metadata. A missing alternate after a lock or a denied content request cannot establish deletion. |
| Permission to read the site is unknown, the folder scan is incomplete, an app error occurred, or a lock remains | Preserve the gap when recovery fails. A link cannot settle these failures. Retry after the provider wait or investigate the app configuration. |

Activity returns `chatSourceExclusions.metadataOnlyItems` on completed and partial
snapshots with exclusions. This is the snapshot-wide count of published attachment
and hosted-content metadata without source bytes, including reused inventories.
`fileBytesCaptured: false` applies only to those entries. The snapshot can still
contain other files. Each excluded attachment has no stored file object. New
attachment records carry `chat_catalogue_source_exclusion` with a reason and the
available status and provider code. The worker logs aggregate observations as
`chat_source_exclusion`. Use the published count to measure coverage. A repeated
observation is not another file.

HTML and JSON exports and the restore ZIP's `.UNAVAILABLE.txt` include a sanitized
HTTPS reference when present. The HTML shows it as escaped, copyable text without
contacting the source. Opening the link later requires access to the original
file. A previously captured blob that fails verification remains an integrity error.
Fresh captures retry file references. An unchanged incremental can reuse the earlier
inventory until a new observation or scheduled reconciliation. Existing restore
points are immutable.

### Verification on December 16

An app-only dev read recovered a 379,768-byte file via share content after simulated
primary download failures. Its SHA-256 matched the independent original download
and the isolated SeaweedFS readback. Simulated denial of both content routes saved
only a reference. A subsequent capture recovered the file. Real Graph responses
included a nonexistent path returning 404 and a web card returning 403. The checks
used synthetic message fixtures and real file reads. HTML, JSON and restore ZIP
readback confirmed the expected links and status codes for all three cases.

A separate read across six dev profiles injected 400 or 403 at the share and
library path lookups and refused the primary content request. All six files
were found in their parent folders and retrieved through share content. Their
957,566 bytes matched independent downloads by SHA-256.

Two disposable PostgreSQL runs used 930 synthetic attachment references in six chats,
matching the reported frequency of 328 HTTP 400, 15 HTTP 403 and 587 HTTP 404
observations. With explicit evidence for each exclusion, 930 references were
published with zero uploaded file bytes. Replacing two verified cases with bare
errors produced 928 exclusions and two incomplete chats. These are controlled
classification checks. Historical counts cannot establish how many unique files
will be recoverable in the customer tenant.

## When Microsoft returns 423 Locked

[Microsoft Graph's 423 response](https://learn.microsoft.com/en-us/graph/errors)
identifies a lock on the requested resource. It does not identify the owner,
duration or scope of that lock. Repeated warnings can concern one file.

```mermaid
flowchart TD
    A["Earlier behavior"] --> B["First 423 ended the file attempt"]
    C["Current Teams file capture"] --> D{"423 with Retry-After?"}
    D -->|Yes| E["Keep gap and suppress the same request during the wait in this capture"]
    D -->|No| F{"Which request returned 423?"}
    F -->|Share| G["Check the known library path through Graph when available"]
    G -->|Still blocked| H["Check an earlier ID scoped to this tenant, chat, message and attachment"]
    F -->|Library path| H
    F -->|Temporary file download| I["Request Graph content once using verified IDs"]
    G -->|Readable| J["Validate current version and bytes before publication"]
    H -->|Readable| J
    I -->|Readable| J
    H -->|Still unavailable| K["Preserve the safe link and report a partial capture"]
    I -->|Still unavailable| K
    E --> K
    K --> L["Recheck on a later capture"]
```

Only existing application access is used. No locks, site settings or permissions
are changed. Alternate routes use the same app. A 404 or 410 from an alternate
lookup after a 423 cannot establish that a locked file was deleted. A persistent
lock remains an unresolved required attachment. The in-capture wait is keyed by
parent message and attachment. It needs no tenant database schema change.

All six dev drive roots returned 200 with app-only access. A scoped test injected
423 on the share and the temporary download. Live Graph path and content reads
recovered a file whose 379,768 bytes and SHA-256 matched independent readback
from SeaweedFS. With the path also blocked, a live Graph lookup by previous ID
verified the existing file. When all routes were blocked, the result remained
partial with the reference retained. With Retry-After, the test saw one locked
share request and zero additional requests for that attachment. Clearing the
injected fault allowed the next capture to complete. This test did not change
a site lock or establish whether any historical customer file is readable.

## Reading one warning

The following excerpt uses synthetic values and a shortened fingerprint.

```text
phase=CHAT_ATTACHMENT status=None code=untrustedTarget target_stage=reference rejection_rule=port_not_allowed rejected_hostname=sample-private.sharepoint.com url_fingerprint=e794d80e… attachment_id=attachment
```

| Field | Interpretation |
| --- | --- |
| `target_stage` | `reference` for the original Teams link, `download` for a file URL, `redirect` for a new destination or `graph` for an API endpoint. |
| `rejection_rule` | The first failed check. Use the table below to distinguish a formatting problem from an unsupported destination. |
| `rejected_hostname` | Only the lowercase DNS name, such as `org.sharepoint.com`. The value is absent or `None` if the check failed before a valid name could be extracted. No port, user information, path or query is included. |
| `attachment_id` | The file attachment ID when it fits the safe identifier format. Other IDs are represented by a `sha256:` digest. |
| `url_fingerprint` | SHA-256 of the validation input before removing a document anchor or resolving a relative redirect. A changed signature changes this value. A missing URL has no fingerprint. |

| Rule | Check |
| --- | --- |
| `missing_url`, `missing_host`, `malformed_url` | Empty or non-string reference, no host or parser failure. |
| `leading_space`, `control_character`, `backslash` | References trim leading spaces. Direct targets reject them. Control characters and backslashes are rejected before URL parsing. |
| `invalid_hostname` | Empty, overlong or malformed DNS label, or host over 253 characters. |
| `https_required`, `embedded_credentials` | Require HTTPS and reject user information in the authority. |
| `invalid_port`, `port_not_allowed` | An empty, malformed or out-of-range port, or an explicit port other than 443. |
| `fragment` | A download, redirect or Graph endpoint includes a fragment. Document anchors on original references are excluded from the share lookup. |
| `host_not_allowed`, `graph_path_not_allowed` | Destination outside the permitted hosts or Graph path outside the supported API prefix. |

## Evidence and link retention

The first 50 failure observations per capture are available under
`chat_capture_attempts.evidence_history[].capture_errors`. Use the attempt's tenant and
snapshot to scope access. Match the attachment's `graph_id`, `parent_graph_id` and
observation number before counting distinct gaps. Ordinary external cards keep their
metadata and contribute to `chat_external_references`. They do not generate individual
rejection warnings.

New captures preserve the original share link in the Teams message's
`attachments[].contentUrl` when safe. The capture removes embedded credentials,
recognized authentication parameters and temporary download fields. A link the parser
cannot safely retain can be null. A stored reference alone cannot certify that the
file bytes were backed up. The raw link is excluded from rejection diagnostics.
Treat the remaining hostnames and identifiers as tenant information.

The change requires no schema migration. It does not rewrite existing backups or
reconstruct missing details from prior logs. The previous release's canonical hash is
pinned in the regression suite to protect reads and disaster recovery.

## Reproduction

Run with a disposable PostgreSQL instance and the repository test environment.

```sh
python -m pytest -q tests/shared/test_chat_trace.py tests/shared/test_chat_capture_graph.py \
  tests/shared/test_chat_catalogue_identity.py tests/integration/test_chat_capture_postgres.py \
  tests/services/test_chat_catalogue_dr.py
```

The regression tests verify blocked requests, redaction, safe metadata readback,
partial status and the previous hash. A separate scoped dev check read the same
379,768-byte file by share URL with an anchor, by item ID and through the site and
library path after a forced share 404. The three byte streams matched.

Both the standard catalogue reader and the disaster recovery reader verified 5,376
synthetic metadata records created with `a9d89983`. These included rotating signatures,
embedded user information and anchor variants. The same exercise compares payload and
version hashes. The scoped checks do not establish which hosts were present in older
customer warnings.

## Graph recovery checks

On the scoped dev tenant, the standard share resolved. Changing its port produced
a real Graph 403. The library path recovered the same file. With an injected
blocked storage URL, the worker followed Graph's content redirect and wrote
379,768 bytes. SeaweedFS readback and the SHA-256 digest matched an independent
Graph download. An injected malformed port recovered through the same message's
saved ID. A repeat wrote zero additional bytes.

A separate external web reference received a Graph 403. The exact snapshot
contained the sanitized reference and the unavailable marker, with no file
object. The worker contacted only Graph for that reference. These checks used
a synthetic message, real dev file reads and disposable PostgreSQL and SeaweedFS.
No customer backups were modified or verified. The extra cost depends on how
many links require a Graph lookup or an alternate download.
