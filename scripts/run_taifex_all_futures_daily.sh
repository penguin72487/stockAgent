#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source "$repo_root/scripts/runtime_env.sh"

# Native systemd has no login-shell Windows identity/PATH. Use the enrolled
# bridge before measuring VHDX backing capacity; never relax that reserve.
if ! ensure_enrolled_wsl_identity "$repo_root"; then
  echo "[taifex-futures-daily] enrolled runtime identity unavailable" >&2
  exit 75
fi

# This runner is scheduled after the TAIFEX day session has completed.  The
# downloader's generic default is yesterday so that ad-hoc daytime invocations
# fail conservatively, but using that default here made the scheduled archive
# permanently one session late.
target_session="${TAIFEX_FUTURES_TARGET_SESSION:-$(TZ=Asia/Taipei date +%F)}"
if [[ ! "$target_session" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "[taifex-futures-daily] invalid target session: $target_session" >&2
  exit 2
fi

state_dir="$repo_root/data_tw_index_futures/state"
mkdir -p "$state_dir"
exec 9>"$state_dir/all_futures_daily.lock"
if ! flock -n 9; then
  echo "[taifex-futures-daily] another refresh owns the lock; leaving it running"
  exit 0
fi

# The WSL filesystem's free-space figure can exceed its Windows backing disk.
# Recheck the shared acquisition reserve before materializing any large daily
# sources or projections. Exit 75 leaves the existing source intact; the timer
# will try again when capacity recovers.
run_fintech_python "$repo_root/scripts/check_acquisition_capacity.py" \
  --path "$repo_root/data_tw_index_futures"
run_fintech_python "$repo_root/scripts/check_acquisition_capacity.py" --path "$repo_root/data_tw_futures"

run_fintech_python "$repo_root/scripts/download_tw_index_futures_day_session.py" \
  --output-dir "$repo_root/data_tw_index_futures" \
  --start-year 1998 \
  --end-date "$target_session"

# Build the separate contract-v5 capacity release; the active v4 checkpoint
# stays on its pinned source. New adjusted/listed codes enter through the
# official TAIFEX master; an unknown code fails closed in the dataset builder.
run_fintech_python "$repo_root/scripts/download_taifex_contract_codes.py" \
  --output "$repo_root/data_tw_futures/taifex_contract_codes.csv"

# Preserve official final settlement separately from daily settlement.  The
# collector reuses immutable old receipts and refreshes only the open year and
# recent delivery months on scheduled runs. It does not depend on the legacy
# v4 slot layout, so a full layout must not prevent updating this source.
run_fintech_python "$repo_root/scripts/download_taifex_futures_final_settlement_history.py" \
  --start-date 2014-01-01 \
  --end-date "$target_session" \
  --output-dir "$repo_root/data_tw_futures/final_settlement_v1" \
  --refresh-current

# The membership source is independent of the fixed training-panel layout.
# Capture its result before attempting that build so a full model layout cannot
# prevent source acquisition, and a membership failure cannot suppress a build.
membership_rc=0
run_fintech_python "$repo_root/scripts/download_taifex_contract_codes.py" \
  --output "$repo_root/data_tw_futures/taifex_contract_codes.csv" \
  --stock-futures-only || membership_rc=$?

portfolio_rc=0
run_fintech_python "$repo_root/scripts/build_taifex_futures_portfolio_daily.py" \
  --source "$repo_root/data_tw_index_futures/all_futures_daily_sessions.parquet" \
  --official-product-codes "$repo_root/data_tw_futures/taifex_contract_codes.csv" \
  --slot-count 2560 \
  --output-root "$repo_root/data_tw_futures/taifex_portfolio_daily_v5" || portfolio_rc=$?

if (( membership_rc != 0 )); then
  echo "[taifex-futures-daily] stock-futures membership refresh failed: exit $membership_rc" >&2
fi
if (( portfolio_rc != 0 )); then
  echo "[taifex-futures-daily] portfolio panel refresh failed: exit $portfolio_rc" >&2
  exit "$portfolio_rc"
fi
exit "$membership_rc"
