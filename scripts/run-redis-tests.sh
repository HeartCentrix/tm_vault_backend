#!/usr/bin/env bash
# Each test launches a private, non-persistent Redis on its own Unix socket.
set -euo pipefail
cd "$(dirname "$0")/.."
command -v redis-server >/dev/null || { echo "Install redis-server for the Redis checks." >&2; exit 1; }
unset REDIS_URL REDIS_PASSWORD REDIS_HOST
export ALLOW_DEV_JWT_SECRETS=true JWT_SECRET
JWT_SECRET=$(python -c 'import secrets; print(secrets.token_hex(32))')
# Provider concurrency and HTTP tests use PostgreSQL as well as Redis.
exec bash scripts/run-postgres-tests.sh \
  tests/integration/test_{graph_admission_redis,provider_admission,mailbox_admission}.py \
  tests/integration/test_{provider_concurrency_drain,provider_http_runtime,chat_provider_pacing}.py
