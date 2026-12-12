#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source "$repo_root/scripts/runtime_env.sh"

if ! ensure_enrolled_wsl_identity "$repo_root"; then
  echo "[taifex-auxiliary] enrolled runtime identity unavailable" >&2
  exit 75
fi

# The registered timer runs after publication. Keep an explicit completed
# session override for bounded daytime recovery; the CLI's conservative
# yesterday default must not make the scheduled option archive a day late.
target_session="${TAIFEX_AUXILIARY_TARGET_SESSION:-$(TZ=Asia/Taipei date +%F)}"
if [[ ! "$target_session" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "[taifex-auxiliary] invalid target session: $target_session" >&2
  exit 2
fi

state_dir="$repo_root/data_tw_index_options_daily/state"
mkdir -p "$state_dir"
exec 9>"$state_dir/registered_auxiliary_daily.lock"
if ! flock -n 9; then
  echo "[taifex-auxiliary] another refresh owns the lock; leaving it running"
  exit 0
fi

overall_status=0
run_stage() {
  local stage="$1"
  shift
  local started="$SECONDS"
  local status=0
  "$@" || status="$?"
  echo "[taifex-auxiliary] stage=$stage exit_status=$status elapsed_seconds=$((SECONDS - started))"
  if (( status != 0 )); then
    overall_status=1
  fi
}

# The option projection consumes the futures archive across several passes.
# Serialize that dependency with the existing futures writer, instead of
# discarding minutes of work when its source is atomically replaced mid-build.
mkdir -p "$repo_root/data_tw_index_futures/state"
exec 8>"$repo_root/data_tw_index_futures/state/all_futures_daily.lock"
if ! flock -s -w 1200 8; then
  echo "[taifex-auxiliary] futures source writer remains busy; retry later" >&2
  exit 75
fi
run_stage options_daily run_fintech_python "$repo_root/scripts/download_taifex_option_daily_history.py" \
  --output-dir "$repo_root/data_tw_index_options_daily" \
  --futures-path "$repo_root/data_tw_index_futures/day_session_contracts.parquet" \
  --end-date "$target_session" \
  --start-year 2001 \
  --series-scope all
flock -u 8

run_stage recent_ticks run_fintech_python "$repo_root/scripts/download_taifex_recent_index_derivatives_ticks.py" \
  --output-dir "$repo_root/data_tw_index_derivatives_ticks" \
  --days 30

run_stage final_settlement run_fintech_python "$repo_root/scripts/download_taifex_final_settlement_history.py" \
  --output-dir "$repo_root/data_tw_index_options_daily" \
  --refresh

exit "$overall_status"
