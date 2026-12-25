#!/usr/bin/env bash
# Create a clean, disposable pair from committed source. No application startup.
set -euo pipefail
backend=$(cd "$(dirname "$0")/.." && pwd -P)
frontend=$(cd "${1:-$backend/../tm_vault}" && pwd -P)
parent=$(cd "${2:-$backend/..}" && pwd -P)
for tool in git tar python3.11 node npm; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 2; }
done
node -e 'if (process.versions.node.split(".")[0] !== "22") throw Error("Use Node 22")'
umask 077
work=$(mktemp -d "$parent/tmv-check.XXXXXXXX")
echo "Disposable source and results are in $work"
mkdir "$work"/{home,tmp,tm_backend,tm_vault}
for repo in "$backend" "$frontend"; do
  dest=tm_backend
  if [[ $repo == "$frontend" ]]; then dest=tm_vault; fi
  revision=$(git -C "$repo" rev-parse --verify HEAD)
  printf '%s %s\n' "$dest" "$revision" | tee -a "$work/revisions"
  git -C "$repo" archive "$revision" -- . ':(exclude,glob)**/.env*' \
    ':(exclude,glob)**/*.pem' ':(exclude,glob)**/*.pfx' ':(exclude,glob)**/*.key' |
    tar -xf - -C "$work/$dest"
done
cd "$work"
cmp tm_backend/tests/fixtures/recovery.contract.json tm_vault/src/services/recovery.contract.json
clean=(env -i "HOME=$work/home" "TMPDIR=$work/tmp" "PATH=$PATH" "CI=true")
# Caches may be pre-populated on a disconnected development host.
offline=()
if [[ ${TM_LOCAL_OFFLINE:-0} == 1 ]]; then offline=(--offline); fi
if command -v uv >/dev/null; then
  clean+=("UV_CACHE_DIR=${UV_CACHE_DIR:-$work/home/uv}")
  "${clean[@]}" uv venv --python "$(command -v python3.11)" env
  "${clean[@]}" uv pip install "${offline[@]}" --python env/bin/python -r tm_backend/requirements-test.lock
  "${clean[@]}" uv pip check --python env/bin/python
else
  [[ ${#offline[@]} == 0 ]] || { echo 'Offline Python setup requires uv' >&2; exit 2; }
  "${clean[@]}" python3.11 -m venv env
  "${clean[@]}" env/bin/python -m pip install -r tm_backend/requirements-test.lock
  "${clean[@]}" env/bin/python -m pip check
fi
(
  cd tm_backend
  "${clean[@]}" ALLOW_DEV_JWT_SECRETS=true JWT_SECRET="$(python3.11 -I -c 'import secrets; print(secrets.token_hex(32))')" \
    ../env/bin/python -m pytest -q tests/deploy/test_release_diagnostics.py tests/services/test_gateway_proxy_behavior.py
) | tee backend-smoke.log
(
  cd tm_vault
  "${clean[@]}" npm ci "${offline[@]}" --cache "${npm_config_cache:-$work/home/npm}" --no-audit --no-fund
  "${clean[@]}" node scripts/check-ui-map.mjs
  "${clean[@]}" npm test
  "${clean[@]}" npm run build -- --manifest
  "${clean[@]}" node scripts/check-route-bundles.mjs
) | tee frontend-smoke.log
echo "Local checks passed for the pair in $work/revisions"
