# Sync and regression checklist

Use a separate evidence directory for each pair of revisions. Record sanitized output, test counts and CI links. A check that did not run remains open.

## Before integration

- [ ] Confirm both working trees are clean and on `dev-ak`. Record commit hashes and inspect divergence from the advertised source tips.
- [ ] Review new migrations, worker protocols, route contracts, Activity shapes and dependency lockfiles. Coordinate overlapping work with its owner. Resolve conflicts or rewritten upstream history before continuing.
- [ ] For an authorized sync, fetch the relevant branches into local tracking refs. Integrate on the working branch only. Preserve independent task commits and review the diff. Avoid force pushes or changing the source branch.
- [ ] Run these commands from the backend root with the frontend beside it. The diagnostic is offline by default.

```bash
for repo in . ../tm_vault; do
  git -C "$repo" status --short --branch
  git -C "$repo" ls-remote --refs origin refs/heads/dev-ak refs/heads/master
  git -C "$repo" rev-list --left-right --count origin/master...HEAD
done
python3 scripts/release_diagnostics.py --frontend ../tm_vault
```

The counts use the local tracking ref. If the advertised master differs, refresh tracking data before relying on those counts. Review any nonzero left count. Preserve local changes.

## Regression evidence

- [ ] Run the [isolated build pair](dev-local-check.md) for committed revisions. Run the full backend unit command in the [README](../README.md#local-development). Record pass, skip and deselection counts separately.
- [ ] Run the disposable PostgreSQL, Redis and [workload suites](dev-workloads.md). Investigate warnings and unexpected skips. Avoid adding counts across overlapping suites.
- [ ] From the frontend, run lint, hook order, UI map, Vitest, OAuth and standalone regressions. Build with the manifest, check route bundles and run the synthetic browser suite.
- [ ] Verify [point recovery and retention](dev-recovery-retention.md), tenant boundaries and partial outcomes. Reconcile downloads, restores and cancellations against Activity and audit. Keep hashes and receipts.
- [ ] For a release rehearsal, use an approved isolated environment. Exercise an upgrade from a representative older schema, validate restore and rollback, and record live provider checks separately. A successful source check cannot demonstrate a live migration.

## After publishing to the working branch

- [ ] Run the remote check below. It queries only the two named refs and verifies master ancestry locally. A missing object or shallow checkout can give unknown ancestry. Refresh history and repeat. A changed remote requires review.
- [ ] Confirm both CI workflows ran on the exact commits. Inspect all required jobs. Treat cancelled runs as incomplete and repeat affected gates after changes.

```bash
python3 scripts/release_diagnostics.py --frontend ../tm_vault --check-origin
```

Record UTC date, both tips and master hashes, schema head, lock hashes, fixture result, workflow links, unresolved risks, reviewer and rollback plan. If bytes differ, access crosses tenant boundaries, retained data disappears or an audit event is missing, pause release and use [troubleshooting](dev-troubleshooting.md).
