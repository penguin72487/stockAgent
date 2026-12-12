#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source "$repo_root/scripts/runtime_env.sh"
ensure_enrolled_wsl_identity "$repo_root" || exit 75

source_root="$repo_root/data_taifex_public_history"
run_fintech_python "$repo_root/scripts/check_acquisition_capacity.py" --path "$source_root"
# Acquire the same shared root lock as direct collectors BEFORE opening the
# native state lock. If a handoff changes the path while we are waiting,
# verify the held inode and the mounted workspace before any source write.
run_fintech_python -c 'import sys; from pathlib import Path; from stockagent.data_sync.workspace_source_handoff import guard_path; guard_path(Path(sys.argv[1]))' "$source_root"
mkdir -p "$source_root"
exec 8>>"$source_root/.download.lock"
if ! flock -s -n 8; then
  echo "[taifex-public-history] workspace handoff is active; retry later"
  exit 75
fi
run_fintech_python -c 'import os,sys; from pathlib import Path; from stockagent.data_sync.workspace_source_handoff import guard_locked_path; handle=os.fdopen(os.dup(8),"wb"); guard_locked_path(Path(sys.argv[1]),handle); handle.close()' "$source_root"
state_dir="$source_root/state"
mkdir -p "$state_dir"
exec 9>>"$state_dir/collector.lock"
if ! flock -n 9; then
  echo "[taifex-public-history] another collector owns the lock; leaving it running"
  exit 0
fi

# Independent public sources must still run if another endpoint is unavailable.
# The overall exit status remains nonzero, so release publication stays closed.
failed=0
run_stage() {
  local stage="$1"
  shift
  if "$@"; then
    echo "[taifex-public-history] $stage finished"
  else
    local result=$?
    echo "[taifex-public-history] $stage failed ($result); continuing independent sources" >&2
    if (( result == 75 && failed == 0 )); then failed=75; elif (( result != 75 )); then failed=1; fi
  fi
}

# Download through today's official session if available. Causal availability
# is a separate calendar gate; a missing next session must not delay acquisition.
end_date="$(TZ=Asia/Taipei date +%F)"
history_args=(
  "$repo_root/scripts/download_taifex_public_history.py"
  --output-dir "$repo_root/data_taifex_public_history"
  --session-parquet "$repo_root/data_tw_index_futures/day_session_contracts.parquet"
  --end-date "$end_date"
)

if (( $# == 0 )); then
  for phase in put-call positioning large-trader-range; do
    run_stage "$phase" run_fintech_python "${history_args[@]}" --phase "$phase"
  done
  run_stage openapi run_fintech_python "$repo_root/scripts/download_taifex_openapi_catalog.py" \
    --output-dir "$repo_root/data_taifex_public_history"
  run_stage vix run_fintech_python "$repo_root/scripts/download_taifex_vix_recent.py" \
    --output-dir "$repo_root/data_taifex_public_history" \
    --session-parquet "$repo_root/data_tw_index_futures/day_session_contracts.parquet"
elif [[ "$#" == 1 && "$1" == "--repair-openapi-local" ]]; then
  run_stage openapi-local-recovery run_fintech_python "$repo_root/scripts/download_taifex_openapi_catalog.py" \
    --output-dir "$source_root" --repair-local
else
  run_stage requested-history run_fintech_python "${history_args[@]}" "$@"
fi
exit "$failed"
