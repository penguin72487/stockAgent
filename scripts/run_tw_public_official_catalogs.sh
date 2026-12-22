#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
export STOCKAGENT_RATE_LIMIT_DIR="${STOCKAGENT_RATE_LIMIT_DIR:-$repo_root/artifacts/data_refresh/tw_public/rate-limits}"
export STOCKAGENT_YUANTA_ETF_RESPONSE_SPOOL="$repo_root/artifacts/data_refresh/tw_public/etf-filings/issuer-prepared"
extra_args=()
research_only=0
official_reports_only=0
etf_filings_only=0
issuer_holdings_only=0
etf_history_round=0
for argument in "$@"; do
  case "$argument" in
    --refresh) extra_args=(--refresh) ;;
    --research-only) research_only=1 ;;
    --official-reports-only) official_reports_only=1 ;;
    --etf-filings-only) etf_filings_only=1 ;;
    --issuer-holdings-only) issuer_holdings_only=1 ;;
    --etf-history-round) etf_history_round=1 ;;
    *) echo "usage: $0 [--refresh] [--research-only|--official-reports-only|--etf-filings-only|--issuer-holdings-only|--etf-history-round]" >&2; exit 2 ;;
  esac
done

# Serialize with the canonical TW public producer. The core run
# metadata belongs to the close/pre-open pipeline and is intentionally left
# intact by this independent background source catch-up.
lock_path="/srv/stockagent-live/.locks/tw-public-refresh.lock"
mkdir -p "$(dirname "$lock_path")"
exec 9>"$lock_path"
record_etf_dispatch() {
  local state="$1" path="$repo_root/artifacts/data_refresh/tw_public/etf-filings/dispatch.json"
  local temporary="${path}.tmp.$$"
  if ! (umask 077; mkdir -p "$(dirname "$path")" &&
          printf '{"contract":"tw_official_etf_dispatch_v1","state":"%s","observed_at_utc":"%s","waiting_seconds":%d}\n' \
          "$state" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "${2:-0}" >"$temporary" && mv -fT "$temporary" "$path"); then
    echo "[tw-public-catalogs] unable to record ETF dispatch status" >&2
  fi
}
# Probe the actual registered target before waiting on the opening lock.
# Do not stage a retry-only batch when native publication has no capacity.
# The provider still budgets every real write after admission.
source scripts/runtime_env.sh
download_rc=0
new_versions=0
source_root=/srv/stockagent-live/data_tw_public
working_root="$(run_fintech_python -c 'import sys; from stockagent.service_layout import canonical_service_path; print(canonical_service_path(sys.argv[1]))' "$source_root")"
if run_fintech_python scripts/check_acquisition_capacity.py --path "$working_root"; then
  :
else
  capacity_rc=$?
  if (( etf_history_round )); then
    if (( capacity_rc == 75 )); then record_etf_dispatch waiting_capacity
    else record_etf_dispatch retry_pending; fi
  fi
  exit "$capacity_rc"
fi
if (( etf_history_round )); then
  if ! flock -n 9; then
    record_etf_dispatch waiting_source_lock 480
    # Only the working table needs an exclusive lease. Acquire immutable
    # provider responses while readers hold it, then drain and adopt locally.
    stage_control="$(mktemp -d)"
    (run_fintech_python scripts/stage_yuanta_etf_responses.py --stop-file "$stage_control/stop") 9>&- &
    stage_pid=$!
    finish_preparation() {
      touch "$stage_control/stop"
      wait "$stage_pid" || echo "[tw-public-catalogs] preparation deferred; normal collector will retry" >&2
      rm -f -- "$stage_control/stop"
      rmdir "$stage_control"
    }
    # Stay in the lock queue across timer ticks. A new attempt each minute
    # repeatedly forfeited its place to the next public-market job.
    if flock -E 75 -w 480 9; then
      finish_preparation
      if /usr/bin/bash "$repo_root/scripts/run_outside_tw_opening_resource_window.sh" \
          --minimum-runway-minutes 10 --official-calendar-root /srv/stockagent-live/data_tw_public; then
        :
      else
        window_result=$?
        record_etf_dispatch waiting_opening_window
        if (( window_result == 1 )); then exit 0; fi
        exit "$window_result"
      fi
    else
      lock_result=$?
      finish_preparation
      if (( lock_result != 75 )); then exit "$lock_result"; fi
      record_etf_dispatch waiting_source_lock
      exit 0
    fi
  fi
  record_etf_dispatch running
else
  flock -w 1800 9 || { echo "[tw-public-catalogs] canonical source writer stayed active for 30 minutes" >&2; exit 75; }
fi

merge_download_result() {
  local rc="$1"
  if (( rc != 0 && (download_rc == 0 || download_rc == 75) )); then
    download_rc="$rc"
  fi
}
run_batch() {
  local metadata_dir="$1" started summary fetched rc=0
  shift
  started="$(date +%s)"
  run_fintech_python downloader/download_tw_public_data.py --mode daily \
    --output-dir "$source_root" --run-metadata-dir "$metadata_dir" --timeout 120 --workers 2 "$@" \
    --retry-working-capacity "${extra_args[@]}" || rc=$?
  merge_download_result "$rc"
  summary="$metadata_dir/download_summary.json"
  if [[ -f "$summary" && "$(stat -c %Y "$summary")" -ge "$started" ]]; then
    fetched="$(run_fintech_python -c 'import json,sys; print(int(json.load(open(sys.argv[1], encoding="utf-8"))["fetched_dates"]))' "$summary")"
    new_versions=$((new_versions + fetched))
  fi
}
if (( etf_history_round )); then
  # These two jobs write different datasets and use separate host quotas.
  # Retain the shared publication guard until both bounded jobs drain.
  run_issuer_history() {
    run_batch "$repo_root/artifacts/data_refresh/tw_public/etf-filings/issuer-holdings" \
      --datasets official_etf_issuer_holdings --max-dates 1600 --max-background-seconds 155 \
      --date-workers 20 --timeout 15 --retries 0
  }
  pdf_metadata="$repo_root/artifacts/data_refresh/tw_public/etf-filings/holdings"
  pdf_completed=0
  if [[ -f "$pdf_metadata/download_summary.json" ]]; then
    pdf_completed="$(stat -c %Y "$pdf_metadata/download_summary.json")"
  fi
  if (( $(date +%s) - pdf_completed >= 480 )); then
    (run_issuer_history; exit "$download_rc") &
    issuer_pid=$!
    run_batch "$pdf_metadata" --datasets official_etf_filing_holdings --max-dates 384 \
      --max-background-seconds 120 --date-workers 8 --timeout 18 --retries 0
    wait "$issuer_pid" || merge_download_result "$?"
  else
    run_issuer_history
  fi
  # A nightly report can coincide with TWSE maintenance. Reuse this existing
  # guarded timer to retry only after the recorded source deadline.
  default_state="$source_root/state/twse_settlement_default_history.json"
  if [[ -f "$default_state" ]] && rg -q '"maintenance_retry_at_utc"' "$default_state" &&
      run_fintech_python -c 'import json,sys; from datetime import datetime,UTC; from pathlib import Path; due=json.loads(Path(sys.argv[1]).read_bytes()).get("maintenance_retry_at_utc"); sys.exit(0 if due and datetime.fromisoformat(due)<=datetime.now(UTC) else 1)' "$default_state"; then
    run_batch "$repo_root/artifacts/data_refresh/tw_public/official-research-reports/latest" --datasets official_research_report
  fi
  if (( download_rc == 0 )); then record_etf_dispatch finished; else record_etf_dispatch retry_pending; fi
  exit "$download_rc"
fi
if (( !research_only && !etf_filings_only && !issuer_holdings_only )); then
  run_batch "$repo_root/artifacts/data_refresh/tw_public/official-research-reports/latest" --datasets official_research_report
fi
if (( !official_reports_only && !etf_filings_only && !issuer_holdings_only )); then
  research_dir="$repo_root/artifacts/data_refresh/tw_public/research-platforms/latest"
  if (( ${#extra_args[@]} > 0 )) || ! run_fintech_python -c 'from pathlib import Path; import sys; from downloader.download_tw_public_data import research_batch_current; sys.exit(0 if research_batch_current(Path(sys.argv[1]), Path(sys.argv[2])) else 1)' "$research_dir" "$source_root"; then
    run_batch "$research_dir" --datasets research_platform
  else
    echo "[tw-public-catalogs] Today's verified research cohort is already available."
  fi
  if (( !research_only )); then
    run_batch "$repo_root/artifacts/data_refresh/tw_public/catalogs/latest" --datasets gcis fsc
  fi
fi
if (( !research_only && !official_reports_only && !issuer_holdings_only )); then
  run_batch "$repo_root/artifacts/data_refresh/tw_public/etf-filings/indexes" \
    --datasets official_etf_filing_index --timeout 25 --retries 1
  run_batch "$repo_root/artifacts/data_refresh/tw_public/etf-filings/holdings" \
    --datasets official_etf_filing_holdings --max-dates 768 --timeout 25 --retries 1
fi
if (( !research_only && !official_reports_only && !etf_filings_only )); then
  run_batch "$repo_root/artifacts/data_refresh/tw_public/etf-filings/issuer-holdings" \
    --datasets official_etf_issuer_holdings --max-dates 2048 --date-workers 8 --timeout 20 --retries 1
fi
flock -u 9
if (( new_versions > 0 )); then
  if ! run_fintech_python scripts/publish_tw_public_cold_release.py --timeout-seconds 7200 --defer-stale-derived-receipts; then
    echo "[tw-public-catalogs] cold publication remains pending; see cold_publish/latest.json" >&2
  fi
fi
exit "$download_rc"
