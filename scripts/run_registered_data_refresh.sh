#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source "$repo_root/scripts/runtime_env.sh"

# PID 1 does not inherit the login WSL identity or Windows executable PATH.
# Prepare the existing enrolled bridge before checking physical backing space.
if ! ensure_enrolled_wsl_identity "$repo_root"; then
  printf '%s\n' 'Registered refresh deferred: enrolled runtime identity unavailable' >&2
  exit 75
fi

# Reject a new cycle before credentials, provider calls or source writes. Keep
# the existing policy floor; exit 75 leaves retrying to the original timer.
refresh_scope="${1:-daily}"
if [[ "$refresh_scope" == "crypto-daily" ]]; then
  run_fintech_python "$repo_root/scripts/check_acquisition_capacity.py" --path "$repo_root" --crypto-daily
  # The minute writers remain independently scheduled. Read their sealed
  # generations after UTC midnight; this scope never constructs an API client.
  pids=()
  for provider in binance okx bybit; do
    POLARS_MAX_THREADS=2 OMP_NUM_THREADS=2 run_fintech_python -m downloader.materialize_ohlcv_daily \
      --input-dir "data_${provider}/1m" --output-dir "data_${provider}/daily" \
      --provider "$provider" --workers 3 --immutable-source-snapshot \
      --lock-timeout-seconds "${CRYPTO_DAILY_LOCK_WAIT_SECONDS:-360}" &
    pids+=("$!")
  done
  result=0
  for pid in "${pids[@]}"; do
    if wait "$pid"; then continue; else rc=$?; fi
    if (( rc != 75 )); then result=1; elif (( result == 0 )); then result=75; fi
  done
  exit "$result"
fi
run_fintech_python "$repo_root/scripts/check_acquisition_capacity.py" --path "$repo_root"

if [[ -f "$repo_root/.env" ]]; then
  # Only runner settings belong in every child. Provider clients load their own keys.
  exec {settings_fd}< <(run_fintech_python -m scripts.registered_refresh_settings)
  settings_pid=$!
  mapfile -d '' -t refresh_settings <&"$settings_fd"
  exec {settings_fd}<&-
  wait "$settings_pid"
  if (( ${#refresh_settings[@]} )); then export "${refresh_settings[@]}"; fi
fi

run_fintech_python "$repo_root/scripts/audit_data_credentials.py"

common_env=(
  RUN_MODE=once
  MAX_CYCLES=1
  FAIL_FAST=0
  DAILY_PARALLEL_GROUPS=1
  RUN_TW_PUBLIC_DATA=0
  RUN_ALPACA_US=0
  RUN_DATA_QUALITY_AUDIT=0
  RUN_FRED_CRYPTO_MACRO=0
  CRYPTO_ACTIVE_INTRADAY_GRAIN=1m
  RUN_CRYPTO_TRADE_TICKS=0
  RUN_CRYPTO_ORDER_BOOK=0
  RUN_CRYPTO_LIQUIDATIONS=0
  YAHOO_DAILY_DISCOVER_SYMBOLS=1
  YAHOO_INCLUDE_US_DELISTED=1
  YAHOO_STEP_TIMEOUT_SECONDS=0
)

case "$refresh_scope" in
  daily|daily-deferred)
    daily_run_id="registered-daily-$(date -u +%Y%m%dT%H%M%S%NZ)"
    resume_args=()
    if [[ "$refresh_scope" == daily-deferred ]]; then
      [[ $# == 2 && -n "$2" ]] || exit 2
      resume_args=(--deferred-of "$2")
    fi
    rc=0
    env "${common_env[@]}" \
      CRYPTO_SOURCE_LOCK_TIMEOUT_SECONDS="${CRYPTO_BACKGROUND_LOCK_WAIT_SECONDS:-21600}" \
      RUN_ID="$daily_run_id" \
      LOCK_FILE="$repo_root/artifacts/daily_downloader/registered_daily.lock" \
      RUN_LOG_DIR="$repo_root/artifacts/daily_downloader/registered_daily" \
      RUN_RECORD_FILE="$repo_root/artifacts/daily_downloader/registered_daily_runs.tsv" \
      RUN_YAHOO=1 \
      YAHOO_ASSETS="us_stocks forex" \
      RUN_FRANKFURTER=1 \
      FRANKFURTER_OUTPUT_DIR="$repo_root/data_forex_frankfurter" \
      RUN_CEX_PERP=0 \
      CRYPTO_TAIL_ONLY=1 \
      CRYPTO_HISTORICAL_FEATURES=0 \
      RUN_CRYPTO_DAILY_MATERIALIZE=0 \
      RUN_DUNE_CRYPTO_HISTORY=1 \
      RUN_CRYPTO_ETF_HISTORY=1 \
      RUN_FRED_CRYPTO_MACRO=1 \
      "$repo_root/downloader/run_daily_all_markets.sh" "${resume_args[@]}" || rc=$?
    # Only one follow-up after the parallel providers release their leases.
    # Re-run dispatch admission and recheck the last completed cycle under
    # the original lock. A second deferral stays with the normal timer.
    if [[ "$refresh_scope" == daily && "$rc" == 75 ]]; then
      retry_delay="$(run_fintech_python -m downloader.registered_runtime_log daily --retry-delay-of "$daily_run_id")" || exit 75
      [[ "$retry_delay" =~ ^[0-9]{1,3}$ ]] && (( retry_delay <= 300 )) || exit 75
      if (( retry_delay > 0 )); then
        printf '[daily] waiting %s seconds for deferred receipts without holding the writer lock\n' "$retry_delay"
        sleep "$retry_delay"
      fi
      exec bash "$repo_root/scripts/run_registered_data_refresh.sh" daily-deferred "$daily_run_id"
    fi
    exit "$rc"
    ;;
  intraday)
    exec env "${common_env[@]}" \
      RUN_ID="registered-intraday-$(date -u +%Y%m%dT%H%M%S%NZ)" \
      LOCK_FILE="$repo_root/artifacts/daily_downloader/registered_intraday.lock" \
      RUN_LOG_DIR="$repo_root/artifacts/daily_downloader/registered_intraday" \
      RUN_RECORD_FILE="$repo_root/artifacts/daily_downloader/registered_intraday_runs.tsv" \
      RUN_YAHOO=0 \
      YAHOO_ASSETS="" \
      RUN_FRANKFURTER=0 \
      RUN_CEX_PERP=1 \
      CRYPTO_TAIL_ONLY=1 \
      CRYPTO_HISTORICAL_FEATURES=0 \
      RUN_CRYPTO_DAILY_MATERIALIZE=0 \
      RUN_CRYPTO_REFERENCE=1 \
      RUN_FREE_PUBLIC_CONTEXT=0 \
      RUN_COINMETRICS_COMMUNITY=0 \
      RUN_DUNE_CRYPTO_HISTORY=0 \
      RUN_CRYPTO_ETF_HISTORY=0 \
      "$repo_root/downloader/run_daily_all_markets.sh"
    ;;
  features)
    # Bybit's minute collector has no separate historical feature leg.
    # Its scheduled minute owner already issues this exact request.
    exec env "${common_env[@]}" \
      CRYPTO_SOURCE_LOCK_TIMEOUT_SECONDS="${CRYPTO_BACKGROUND_LOCK_WAIT_SECONDS:-21600}" \
      RUN_ID="registered-features-$(date -u +%Y%m%dT%H%M%S%NZ)" \
      LOCK_FILE="$repo_root/artifacts/daily_downloader/registered_features.lock" \
      RUN_LOG_DIR="$repo_root/artifacts/daily_downloader/registered_features" \
      RUN_RECORD_FILE="$repo_root/artifacts/daily_downloader/registered_features_runs.tsv" \
      RUN_YAHOO=0 \
      YAHOO_ASSETS="" \
      RUN_FRANKFURTER=0 \
      RUN_CEX_PERP=1 \
      RUN_BYBIT_PERP=0 \
      CRYPTO_TAIL_ONLY=1 \
      CRYPTO_HISTORICAL_FEATURES=1 \
      OKX_SKIP_FUNDING_ARCHIVE=1 \
      RUN_CRYPTO_DAILY_MATERIALIZE=0 \
      RUN_CRYPTO_REFERENCE=0 \
      RUN_FREE_PUBLIC_CONTEXT=0 \
      RUN_COINMETRICS_COMMUNITY=0 \
      RUN_DUNE_CRYPTO_HISTORY=0 \
      RUN_CRYPTO_ETF_HISTORY=0 \
      RUN_FRED_CRYPTO_MACRO=0 \
      "$repo_root/downloader/run_daily_all_markets.sh"
    ;;
  backfill)
    # A full-history cycle exhausted memory while independent providers held
    # decoded history at the same time. Keep concurrency inside each active
    # provider and yield busy writer scopes promptly to the next provider.
    # An explicitly requested crypto-only repair can resume failed exchange
    # groups while the original run still finishes its independent Yahoo work.
    # The provider's own source/writer locks continue to serialize all writes.
    backfill_yahoo=1
    backfill_id="registered-backfill"
    backfill_lock="$repo_root/artifacts/daily_downloader/registered_backfill.lock"
    if [[ "${BACKFILL_CRYPTO_ONLY:-0}" == "1" ]]; then
      backfill_yahoo=0
      backfill_id="registered-backfill-crypto-repair"
      backfill_lock="$repo_root/artifacts/daily_downloader/registered_backfill_crypto_repair.lock"
    elif [[ "${BACKFILL_CRYPTO_ONLY:-0}" != "0" ]]; then
      echo "BACKFILL_CRYPTO_ONLY must be 0 or 1" >&2
      exit 2
    fi
    exec env "${common_env[@]}" \
      DAILY_PARALLEL_GROUPS="${BACKFILL_PARALLEL_PROVIDERS:-0}" \
      CRYPTO_SOURCE_LOCK_TIMEOUT_SECONDS="${CRYPTO_BACKGROUND_LOCK_WAIT_SECONDS:-30}" \
      RUN_ID="${backfill_id}-$(date -u +%Y%m%dT%H%M%S%NZ)" \
      LOCK_FILE="$backfill_lock" \
      RUN_LOG_DIR="$repo_root/artifacts/daily_downloader/registered_backfill" \
      RUN_RECORD_FILE="$repo_root/artifacts/daily_downloader/registered_backfill_runs.tsv" \
      RUN_YAHOO="$backfill_yahoo" \
      YAHOO_ASSETS="us_stocks" \
      YAHOO_VERIFY_US_HISTORY_HEAD=1 \
      YAHOO_HISTORY_START_DATE=1900-01-01 \
      DAILY_STALE_MAX_LAG_DAYS=0 \
      RUN_FRANKFURTER=0 \
      RUN_CEX_PERP=1 \
      OKX_WORKERS="${BACKFILL_OKX_WORKERS:-8}" \
      BYBIT_WORKERS="${BACKFILL_BYBIT_WORKERS:-8}" \
      BINANCE_WORKERS="${BACKFILL_BINANCE_WORKERS:-12}" \
      BINANCE_FEATURE_WORKERS="${BACKFILL_BINANCE_FEATURE_WORKERS:-8}" \
      CRYPTO_TAIL_ONLY=0 \
      CRYPTO_HISTORICAL_FEATURES=1 \
      RUN_CRYPTO_REFERENCE=0 \
      RUN_FREE_PUBLIC_CONTEXT=0 \
      RUN_COINMETRICS_COMMUNITY=0 \
      RUN_DUNE_CRYPTO_HISTORY=0 \
      RUN_CRYPTO_ETF_HISTORY=0 \
      "$repo_root/downloader/run_daily_all_markets.sh"
    ;;
  *)
    echo "usage: $0 {daily|daily-deferred RUN_ID|intraday|crypto-daily|features|backfill}" >&2
    exit 2
    ;;
esac
