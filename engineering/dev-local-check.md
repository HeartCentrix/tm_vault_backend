# Reproduce the local build pair

Use [local-check.sh](../scripts/local-check.sh) to check two **committed** revisions without replacing installed dependencies or starting any services. It reads the two current HEADs and writes their hashes into a private, newly created directory. Uncommitted edits are excluded. Run [release diagnostics](../scripts/release_diagnostics.py) separately to check working trees and migration ancestry.

## Prerequisites

Use Bash, Git, tar, Python 3.11 available as `python3.11`, Node 22 and npm. The script uses uv when available. Otherwise Python needs venv and pip. Run from the backend repository with the frontend beside it. The second argument is an existing parent directory with space for a separate environment, dependencies, build and logs. Default output goes beside the backend repository.

```bash
bash scripts/local-check.sh ../tm_vault ..
```

Both archives exclude environment files and common private key and certificate formats. The installer and tests inherit a minimal environment with a temporary home. Dependency installation runs package build scripts, so use trusted commits and a clean tool path. The first installation needs registry access. No cloud, broker or database credentials are required.

For a repeat run on a machine with uv, use dedicated caches. Run the first invocation online. The offline option instructs both package managers to require populated caches. It does not sandbox network access by arbitrary package lifecycle scripts.

```bash
export UV_CACHE_DIR="$(cd .. && pwd)/tm-check-uv"
export npm_config_cache="$(cd .. && pwd)/tm-check-npm"
bash scripts/local-check.sh ../tm_vault ..
TM_LOCAL_OFFLINE=1 bash scripts/local-check.sh ../tm_vault ..
```

## Read the result

- A successful run prints the path to `revisions`. Check that both hashes are the intended commits. Each run uses a fresh directory, including retries.
- Review `backend-smoke.log` for gateway and diagnostic tests. Review `frontend-smoke.log` for UI map checks, Vitest, TypeScript, the production build and lazy bundle validation. Installation errors may appear on the terminal.
- If a cache entry is missing, retry online with the same cache paths. Never substitute credentials from a deployed environment. Inspect failure logs before sharing them.
- This check omits browser, retention, live tenant and fleet tests. Follow [workload verification](dev-workloads.md) for the isolated database suite. Keep only the evidence you need. Each printed disposable directory can be removed after inspection without touching either working tree.
