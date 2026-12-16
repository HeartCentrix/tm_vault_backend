# Diagnosing rejected Teams attachment links

[December 15 report, section 4](backup-recovery-1216.md) · [Teams partial results](teams-partial-reasons.md)

Search backup worker warnings for `chat_capture_failure` with `code=untrustedTarget`.
TM Vault rejected the target locally. A Graph request may have supplied the reference
or returned a redirect, but the worker did not request the rejected destination.
One attachment can generate a warning on each observation pass.

## What changed

```mermaid
flowchart LR
  subgraph Previous["Previous behavior"]
    A["Invalid reference"] --> B["Generic untrustedTarget"]
    C["Unparseable URL in message"] --> D["Message capture could fail before validation"]
  end
  subgraph Current["Implemented behavior"]
    E["Teams message"] --> F["Store sanitized link in message metadata"]
    E --> G["Check original attachment URL"]
    G -->|Approved| H["Resolve via Graph and validate each download or redirect"]
    G -->|Ordinary external card| I["Keep metadata and count external references"]
    G -->|Rejected| J["Log rejection details and record unresolved attachment"]
    H -->|Rejected destination| J
    J --> K["Preserve readable message and report the gap"]
  end
```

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
| `url_fingerprint` | SHA-256 of the exact supplied string before removing a document anchor or resolving a relative redirect. A changed signature changes this value. A missing URL has no fingerprint. |

| Rule | Check |
| --- | --- |
| `missing_url`, `missing_host`, `malformed_url` | Empty or non-string reference, no host or parser failure. |
| `leading_space`, `control_character`, `backslash` | Leading space, ASCII control characters including DEL, or a backslash. Check before the URL parser can normalize the input. |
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
