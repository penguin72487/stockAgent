#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

source scripts/service_env_data.sh
role=discord
case "${1:-}" in --retry-check-only|--request-due-retry|--request-due-work|--verify-code-only) role=control ;; esac
if [[ "$role" != control && -f "$REPO_ROOT/.env" ]]; then
  stockagent_service_env "$REPO_ROOT/.env" quotes
fi
if [[ -f "$REPO_ROOT/services/discord_bot/.env" ]]; then
  stockagent_service_env "$REPO_ROOT/services/discord_bot/.env" "$role"
fi

# shellcheck disable=SC1091
source "$REPO_ROOT/scripts/runtime_env.sh"
run_fintech_python "$REPO_ROOT/scripts/run_discord_artifact_with_owner.py" "$@"
