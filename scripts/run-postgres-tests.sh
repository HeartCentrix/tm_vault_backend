#!/usr/bin/env bash
# Run the recovery, audit and retention gates on a new private database.
# Requires Docker and a Python environment installed from requirements-test.lock.
set -euo pipefail
cd "$(dirname "$0")/.."
image=$(awk '/image: postgres:16-alpine@sha256:/{print $2;exit}' docker-compose.yml)
[[ -n "$image" ]] || { echo "Pinned PostgreSQL image missing" >&2; exit 1; }
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(python -c 'import secrets; print(secrets.token_hex(24))')
cid=$(docker run --rm -d --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD \
  -p 127.0.0.1::5432 "$image")
trap 'docker rm -f "$cid" >/dev/null' EXIT
for attempt in {1..60}; do
  if docker exec "$cid" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
  if (( attempt == 60 )); then echo "Test database did not start" >&2; exit 1; fi
  sleep 1
done
port=$(docker port "$cid" 5432/tcp)
[[ "$port" =~ ^127\.0\.0\.1:[0-9]+$ ]] || exit 1
export TMVAULT_TEST_DATABASE_URL="postgresql+asyncpg://postgres:$POSTGRES_PASSWORD@$port/postgres"
export DATABASE_URL="$TMVAULT_TEST_DATABASE_URL"
unset POSTGRES_PASSWORD TMVAULT_TEST_RUNTIME_DATABASE_URL
export ALLOW_DEV_JWT_SECRETS=true JWT_SECRET
JWT_SECRET=$(python -c 'import secrets; print(secrets.token_hex(32))')
if (( $# == 0 )); then
  set -- \
    tests/integration/test_{item_retention,retention_policy,retention_audit}_postgres.py \
    tests/integration/test_{archive_restore_receipts,export_cancel,chat_export_cancel_scope,restore_history,json_projection}_postgres.py \
    tests/integration/test_{azure,m365}_{download,recovery}_audit_postgres.py
fi
python scripts/required-integration.py "$@"
