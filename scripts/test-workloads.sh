#!/usr/bin/env bash
# One disposable database per invocation. Only named synthetic suites are eligible.
set -euo pipefail
cd "$(dirname "$0")/.."
groups=(mail calendar collaboration files productivity identity azure audit)
if [[ ${1:-} == --list ]]; then
  printf '%s\n' "${groups[@]}"
  exit 0
fi
if (( $# == 0 )); then set -- "${groups[@]}"; fi
declare -A seen=()
tests=()
for group in "$@"; do
  case "$group" in
    mail) suites=(
      mailbox_account_calendar_postgres
      mail_attachment_cross_mailbox_postgres
      multi_point_export_postgres
    ) ;;
    calendar) suites=(
      calendar_attachment_recovery_postgres
      calendar_contact_tombstones_postgres
      contact_worker_recovery_postgres
    ) ;;
    collaboration) suites=(
      chat_link_recovery_postgres
      chat_export_fallback_postgres
      group_mailbox_postgres
    ) ;;
    files) suites=(
      onedrive_download_version_postgres
      sharepoint_library_paths_postgres
      json_projection_postgres
    ) ;;
    productivity) suites=(
      planner_todo_reuse_postgres
      onenote_roundtrip_postgres
      power_bi_recovery_postgres
    ) ;;
    identity) suites=(
      entra_restore_receipts_postgres
    ) ;;
    azure) suites=(
      azure_postgres_replay
      azure_download_audit_postgres
      azure_recovery_audit_postgres
    ) ;;
    audit) suites=(
      restore_history_postgres
      m365_download_audit_postgres
      m365_recovery_audit_postgres
    ) ;;
    *) echo "Unknown workload '$group'. Use --list." >&2; exit 2 ;;
  esac
  for suite in "${suites[@]}"; do
    path="tests/integration/test_${suite}.py"
    [[ -f $path ]] || { echo "Missing suite $path" >&2; exit 1; }
    if [[ ! -v seen[$suite] ]]; then
      tests+=("$path")
      seen[$suite]=1
    fi
  done
done
printf 'Required workload suite %s\n' "${tests[@]}"
exec bash scripts/run-postgres-tests.sh "${tests[@]}"
