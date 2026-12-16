# Diagnosing rejected Teams attachment links

[December 15 report, section 4](backup-recovery-1216.md) · [Teams partial results](teams-partial-reasons.md)

Search worker warnings for `chat_capture_failure`, including `rejection_rule` and the final
provider status. A link can fail a local destination check while still identifying
a file in Graph. A local rejection on its own says nothing about Microsoft's access
decision. A single attachment can appear on multiple observation passes.

## What changed

```mermaid
flowchart TD
  subgraph Previous["Before Graph recovery"]
    A["Rejected reference or file destination"] --> B["Stop that file and report a gap"]
  end
  subgraph Current["Implemented recovery"]
    M["Teams message"] --> L["Keep sanitized reference when possible"]
    L --> Q{"Usable web reference?"}
    Q -->|Yes| G["Encode the reference for Graph shares"]
    G -->|Supported path after share failure| P["Graph site and library path"]
    Q -->|No| ID{"Previously captured ID for this exact attachment?"}
    G -->|Unresolved share| ID
    P -->|Unresolved path| ID
    ID -->|Yes| R["Read current drive item by ID"]
    G -->|File| F["Verify drive and item identity"]
    P -->|File| F
    R -->|File| F
    F --> D["Open approved storage stream"]
    D -->|Missing, rejected or expired URL| C["One alternate Graph content route by ID"]
    D -->|Opened| V["Check bytes and version, persist and reconcile"]
    C -->|Validated stream| V
    C -->|Unavailable| E{"Final evidence"}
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

For a missing or rejected download destination, or a storage response of 401, 403,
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
python -m pytest -q tests/shared/test_chat_capture_graph.py \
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
