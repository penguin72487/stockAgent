#!/usr/bin/env bash
set -euo pipefail

finlab_repo_root="${FINLAB_REPO_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
cd "$finlab_repo_root"
source "$finlab_repo_root/scripts/runtime_env.sh"
# Keep the existing control/ledger reserve before SDK startup, credentials or
# source requests. Exit 75 defers this timer pass without changing quota policy.
run_fintech_python "$finlab_repo_root/scripts/check_acquisition_capacity.py" --path "$finlab_repo_root/data_finlab" --record-finlab-status
finlab_python_bin="$(resolve_fintech_python)"
"$finlab_python_bin" -c '
from importlib.metadata import version
from packaging.version import Version
if Version(version("finlab")) < Version("2.1.1"):
    raise SystemExit("[finlab] SDK 2.0.22/2.0.23 were withdrawn; install requirements-finlab.txt before refreshing")
'
finlab_key_timeout_seconds="${FINLAB_SYNC_KEY_TIMEOUT_SECONDS:-600}"
finlab_max_timeouts="${FINLAB_SYNC_MAX_TIMEOUTS:-2}"
if ! [[ "$finlab_key_timeout_seconds" =~ ^[0-9]+$ ]] ||
   ! (( finlab_key_timeout_seconds >= 1 && finlab_key_timeout_seconds <= 3600 )); then
  echo "[finlab] FINLAB_SYNC_KEY_TIMEOUT_SECONDS must be 1..3600" >&2
  exit 2
fi
if ! [[ "$finlab_max_timeouts" =~ ^[0-9]+$ ]] || ! (( finlab_max_timeouts >= 1 )); then
  echo "[finlab] FINLAB_SYNC_MAX_TIMEOUTS must be positive" >&2
  exit 2
fi
command -v timeout >/dev/null || { echo "[finlab] GNU timeout is required" >&2; exit 2; }
finlab_policy_settings="$(run_fintech_python "$finlab_repo_root/scripts/finlab_refresh_policy.py")"
finlab_policy_fields="$(run_fintech_python -c \
  'import json,sys; p=json.loads(sys.argv[1]); print(p["minute_partitions_per_pass"], p["maximum_intraday_passes"], int(p["catalog_current"]), p["history_floor_mb"], p["general_batch_size"], p["processing_threads"], p["tick_partitions_per_pass"])' \
  "$finlab_policy_settings")"
read -r finlab_minute_default_limit finlab_max_intraday_passes finlab_catalog_current finlab_default_history_floor finlab_general_default_limit finlab_processing_threads finlab_tick_default_limit <<< "$finlab_policy_fields"
# Parallelism belongs to stock/range workers, not workers × all host cores.
# These variables affect this collector's children only, never other services.
export POLARS_MAX_THREADS="$finlab_processing_threads"
export OMP_NUM_THREADS="$finlab_processing_threads"
export OPENBLAS_NUM_THREADS="$finlab_processing_threads"
export MKL_NUM_THREADS="$finlab_processing_threads"
export NUMEXPR_NUM_THREADS="$finlab_processing_threads"
finlab_general_batch_size="${FINLAB_SYNC_BATCH_SIZE:-$finlab_general_default_limit}"
if ! [[ "$finlab_general_batch_size" =~ ^[0-9]+$ ]] || ! (( finlab_general_batch_size >= 1 && finlab_general_batch_size <= 64 )); then
  echo "[finlab] FINLAB_SYNC_BATCH_SIZE must be 1..64" >&2
  exit 2
fi
finlab_finite_general_only="${FINLAB_FINITE_GENERAL_ONLY:-0}"
if [[ "$finlab_finite_general_only" != "0" && "$finlab_finite_general_only" != "1" ]]; then
  echo "[finlab] FINLAB_FINITE_GENERAL_ONLY must be 0 or 1" >&2
  exit 2
fi
finlab_max_batches="${FINLAB_SYNC_MAX_BATCHES:-500}"
if [[ "$finlab_finite_general_only" == "1" ]]; then
  finlab_max_batches="${FINLAB_SYNC_MAX_BATCHES:-1}"
  if ! [[ "$finlab_max_batches" =~ ^[0-9]+$ ]] ||
     ! (( finlab_max_batches >= 1 && finlab_max_batches <= 8 && finlab_general_batch_size <= 16 )); then
    echo "[finlab] finite general-only mode requires 1..8 batches of at most 16 keys" >&2
    exit 2
  fi
fi

# The quota resets at 08:00 Taipei time, but live Taiwan opening has a
# protected 08:20–09:10 resource window.  The service itself can run for four
# hours, so a pass started as early as 04:00 can otherwise carry heavy work
# across the opening.  Any such session-day pass only starts keys whose full
# configured timeout plus termination grace fits before 08:18.  Earlier timer
# passes hit the service's four-hour deadline before this boundary.
finlab_preopen=0
finlab_preopen_deadline=0
finlab_reset_confirmed=0
finlab_local_clock="$(TZ=Asia/Taipei date +%H%M%S)"
if [[ "$finlab_local_clock" > "035959" && "$finlab_local_clock" < "082000" ]]; then
  if finlab_calendar_result="$("$finlab_python_bin" "$finlab_repo_root/scripts/check_outside_tw_opening_resource_window.py" \
      --official-calendar-root "$finlab_repo_root/data_tw_public" --session-status)"; then
    finlab_preopen=1
    finlab_preopen_deadline="$(TZ=Asia/Taipei date -d "$(TZ=Asia/Taipei date +%F) 08:18:00" +%s)"
  else
    finlab_calendar_exit=$?
    # Exit 1 can also be an interpreter failure. Only an explicit structured
    # no-session result permits skipping the session-day runway.
    if [[ "$finlab_calendar_exit" != "1" ]] || ! "$finlab_python_bin" -c \
        'import json,sys; sys.exit(0 if json.load(sys.stdin).get("stock_session") is False else 1)' \
        <<< "$finlab_calendar_result"; then
      echo "[finlab] session calendar check failed; deferring rather than risking the opening" >&2
      exit 75
    fi
  fi
fi

mkdir -p "$finlab_repo_root/data_finlab"
exec 9>"$finlab_repo_root/data_finlab/.sync.lock"
if ! flock -n 9; then
  echo "[finlab] another local sync is active; skipping this timer run"
  exit 0
fi

if (( finlab_preopen )) && (( $(date +%s) >= finlab_preopen_deadline )); then
  echo "[finlab] opening protection is too close; waiting for the 09:10 resume"
  exit 0
fi

finlab_has_key_runway() {
  if (( ! finlab_preopen )); then
    return 0
  fi
  local runway_seconds=$((finlab_preopen_deadline - $(date +%s)))
  (( runway_seconds > finlab_key_timeout_seconds + 30 ))
}

finlab_confirm_daily_reset_if_due() {
  local current_clock
  current_clock="$(TZ=Asia/Taipei date +%H%M%S)"
  if (( ! finlab_reset_confirmed )) && [[ "$current_clock" > "075959" && "$current_clock" < "082000" ]]; then
    if ! timeout --signal=TERM --kill-after=10s 140s \
      "$finlab_python_bin" "$finlab_repo_root/scripts/snapshot_finlab_quota.py" \
        --confirm-daily-reset --wait-seconds 120; then
      echo "[finlab] 08:00 reset not yet confirmed by account quota; 09:10 resume remains scheduled"
      return 1
    fi
    finlab_reset_confirmed=1
  fi
}

if ! finlab_has_key_runway; then
  echo "[finlab] pre-open runway ended; next sweep begins at 09:10 Asia/Taipei"
  exit 0
fi
if ! finlab_confirm_daily_reset_if_due; then
  exit 0
fi

if (( finlab_preopen )) && (( $(date +%s) >= finlab_preopen_deadline )); then
  echo "[finlab] quota confirmation exhausted the pre-open runway; waiting for 09:10"
  exit 0
fi

# Reuse a validated recent catalog across short preempted passes. Catalog
# membership is not entitlement/download evidence; refresh at least hourly.
if [[ "$finlab_catalog_current" != "1" ]]; then
  run_fintech_python "$finlab_repo_root/scripts/download_finlab_history.py" discover
fi

# Reuse one SDK process for a bounded group; release in-memory frames after
# each key, never clear FileStorage's source files. Per-key deadlines and the
# outer group watchdog retain timeout recovery without thousands of imports,
# full-catalog scans and repeated metadata calls on short incremental checks.
# The SDK owns its delta handling and authoritative account quota.
# Verified SDK incremental checks ignore FINLAB_SYNC_MIN_QUOTA_MB. That local
# reserve applies only to new history / whole-object streaming; quota-deferred
# prefixes are scanned past before the per-process actual-attempt limit.
# A single oversized key is already recorded and cooled down by sync_selection.
# Stop only after consecutive SDK timeouts: an intervening completed SDK call
# proves the worker can still advance to later catalog keys.
finlab_consecutive_timeouts=0
finlab_state="not_run"
finlab_resume_options=()
if (( finlab_preopen )); then
  finlab_general_batch_size=1  # The original full-key opening runway stays binding.
fi
finlab_group_timeout_seconds=$((finlab_key_timeout_seconds * finlab_general_batch_size))
finlab_handoff_options=()
if [[ "$finlab_finite_general_only" == "0" ]]; then
  finlab_handoff_options=(--allow-stock-minute-handoff)
fi
for ((finlab_batch = 1; finlab_batch <= finlab_max_batches; finlab_batch++)); do
  if ! finlab_has_key_runway; then
    echo "[finlab] pre-open runway ended; next sweep begins at 09:10 Asia/Taipei"
    break
  fi
  # A pass started before 08:00 must not bypass the same reset confirmation
  # that a newly started pass would perform after crossing 08:00.
  if ! finlab_confirm_daily_reset_if_due; then
    break
  fi
  if ! finlab_has_key_runway; then
    echo "[finlab] reset check consumed the pre-open runway; next sweep begins at 09:10 Asia/Taipei"
    break
  fi
  finlab_attempt_id="${BASHPID}-$(date +%s%N)"
  if timeout --signal=TERM --kill-after=30s "${finlab_group_timeout_seconds}s" \
    "$finlab_python_bin" "$finlab_repo_root/scripts/download_finlab_history.py" sync \
      --attempt-id "$finlab_attempt_id" \
      --limit "$finlab_general_batch_size" \
      --key-timeout-seconds "$finlab_key_timeout_seconds" \
      --maximum-consecutive-timeouts "$finlab_max_timeouts" \
      --refresh-days "${FINLAB_SYNC_REFRESH_DAYS:-1}" \
      --min-quota-remaining-mb "${FINLAB_SYNC_MIN_QUOTA_MB:-$finlab_default_history_floor}" \
      "${finlab_resume_options[@]}" "${finlab_handoff_options[@]}"; then
    finlab_consecutive_timeouts="$(run_fintech_python -c 'import json; from pathlib import Path; print(json.loads(Path("data_finlab/runs/latest.json").read_text()).get("consecutive_timeouts",0))')"
  else
    finlab_sync_exit=$?
    if [[ "$finlab_sync_exit" == "75" ]]; then
      echo "[finlab] new acquisition batch deferred by capacity admission; source progress and retries preserved"
      exit 75
    fi
    if [[ "$finlab_sync_exit" != "124" ]]; then
      echo "[finlab] sync exited unexpectedly code=$finlab_sync_exit" >&2
      exit "$finlab_sync_exit"
    fi
    run_fintech_python "$finlab_repo_root/scripts/download_finlab_history.py" record-timeout \
      --attempt-id "$finlab_attempt_id" \
      --timeout-seconds "$finlab_group_timeout_seconds"
    finlab_consecutive_timeouts=$((finlab_consecutive_timeouts + 1))
  fi
  finlab_resume_options=()
  finlab_result_fields="$(run_fintech_python -c 'import json; from pathlib import Path; r=json.loads(Path("data_finlab/runs/latest.json").read_text()); print(r["state"], r.get("handoff_contract", ""))')"
  read -r finlab_state finlab_handoff_contract <<< "$finlab_result_fields"
  if [[ "$finlab_state" == "priority_handoff" ]]; then
    if [[ ( "$finlab_handoff_contract" == "registered_futures_before_general_history_v1" ||
            "$finlab_handoff_contract" == "registered_stock_minutes_before_general_history_v1" ) &&
          "$finlab_finite_general_only" == "0" ]]; then
      # The catalog always gets its next batch, including after a deferral.
      if [[ "$finlab_handoff_contract" == "registered_futures_before_general_history_v1" ]]; then
        finlab_intraday_options=(--capacity-deferred-priority --futures-workspace-only)
      else
        finlab_intraday_options=(--stock-minute-handoff --max-run-seconds 600)
      fi
      echo "[finlab] running $finlab_handoff_contract under the existing account lock"
      if "$finlab_python_bin" "$finlab_repo_root/scripts/download_finlab_market_intraday.py" \
        --kind tw_minute --priority-only --limit 31 --sync-lock-fd 9 "${finlab_intraday_options[@]}"; then
        :
      else
        finlab_intraday_exit=$?
        echo "[finlab] finite intraday turn returned code=$finlab_intraday_exit; resuming catalog work"
      fi
      finlab_resume_options=(--resume-after-futures-turn)
      finlab_batch=$((finlab_batch - 1))
      continue
    fi
    echo "[finlab] yielding the account to a registered source request at a safe key boundary"
    exit 0
  fi
  if [[ "$finlab_state" != "partial" ]]; then
    break
  fi
  if (( finlab_consecutive_timeouts >= finlab_max_timeouts )); then
    echo "[finlab] consecutive SDK timeouts reached count=$finlab_consecutive_timeouts; remaining datasets stay partial"
    break
  fi
done

# A bounded operator pass can make progress on the due-work gate without
# restarting a paused maintenance timer or entering optional post-sync work.
# The regular catalog, account lock, capacity, opening, quota and receipts
# above remain authoritative; a partial batch is not a completion claim.
if [[ "$finlab_finite_general_only" == "1" ]]; then
  echo "[finlab] finite general-only pass ended; remaining work and timer state are unchanged"
  exit 0
fi

if run_fintech_python -c 'from datetime import UTC, datetime; from pathlib import Path; from stockagent.data.finlab_plan_access import account_plan; raise SystemExit(account_plan(Path("data_finlab"), datetime.now(UTC)) != "free")'; then
  echo "[finlab] confirmed Free scope; limited catalog pass ended"
  exit 0
fi

# An intent may arrive after the final general key. Do not retain the account
# for an optional overlay or intraday pass once that model request is visible.
finlab_daytrade_pending="$(run_fintech_python -c 'from datetime import UTC, datetime; from pathlib import Path; from stockagent.data.finlab_gap_priority import pending_daytrade_priority; print(int(pending_daytrade_priority(Path("data_finlab"), now=datetime.now(UTC))))')"
if [[ "$finlab_daytrade_pending" == "1" ]]; then
  echo "[finlab] yielding the account before optional post-sync work"
  exit 0
fi

if (( finlab_preopen )); then
  echo "[finlab] pre-open acquisition complete; heavy research build deferred until 09:10"
  exit 0
fi

finlab_refresh_research() {
    # The same long-running owner can reach local preparation after hours of
    # acquisition. Do not start a fresh build on an exhausted backing disk.
    run_fintech_python "$finlab_repo_root/scripts/check_acquisition_capacity.py" --path "$finlab_repo_root" || return "$?"
    if run_fintech_python "$finlab_repo_root/scripts/build_finlab_research_overlay.py" --refresh-canonical-base; then
      :
    else
      finlab_research_exit=$?
      if [[ "$finlab_research_exit" == "75" ]]; then
        echo "[finlab] public source writer busy; research deferred, independent minute queue continues"
        return 0
      fi
      return "$finlab_research_exit"
    fi
    # Stage rechecks every source SHA-256; catalog publication requires the
    # resulting freshness receipt. Raw data_finlab stays publish:false.
    if [[ "${FINLAB_PRIVATE_RESEARCH_PUBLISH:-1}" == "1" ]]; then
      if finlab_stage_result="$(run_fintech_python "$finlab_repo_root/scripts/stage_tw_public_finlab_research_release.py")"; then
        :
      else
        finlab_research_exit=$?
        if [[ "$finlab_research_exit" == "75" ]]; then
          echo "$finlab_stage_result"
          echo "[finlab] publication dependency not current at staging; no publication, minute queue continues"
          return 0
        fi
        return "$finlab_research_exit"
      fi
      echo "$finlab_stage_result"
      finlab_should_publish=1
      if [[ "$finlab_stage_result" == *'"event": "finlab_research_stage_unchanged"'* ]]; then
        finlab_publish_ready="$(stockagent-data publish-status tw-public-research-finlab-2014-v4 | run_fintech_python -c 'import json,sys; rows=json.load(sys.stdin)["datasets"]; print(str(rows[0]["publish_ready"]).lower())')"
        if [[ "$finlab_publish_ready" != "true" ]]; then
          echo "[finlab] exact source content unchanged; old staged receipt not republished"
          finlab_should_publish=0
        else
          echo "[finlab] exact source content unchanged; publisher will reuse the identical release"
        fi
      else
        echo "[finlab] current source content changed; publishing audited private release"
      fi
      if [[ "$finlab_should_publish" == "1" ]]; then
        # Seal once under the original stage owner, then let the installed
        # outbox consumer retry transport. A scan failure must not abort this
        # account's minute queue or force another full research refresh.
        finlab_publish_receipt_dir="$finlab_repo_root/artifacts/data_refresh/finlab/publication/commits"
        mkdir -p "$finlab_publish_receipt_dir"
        finlab_publish_receipt="$finlab_publish_receipt_dir/$(date -u +%Y%m%dT%H%M%S%N)-${BASHPID}.json"
        finlab_publish_options=(--result-receipt "$finlab_publish_receipt")
        finlab_defer_scan=0
        if [[ -f "${STOCKAGENT_PACKED_SYNC_ROOT:-/srv/stockagent-packed}/.stockagent-d-primary" ]]; then
          finlab_publish_options+=(--defer-scan)
          finlab_defer_scan=1
        fi
        if stockagent-data publish tw-public-research-finlab-2014-v4 "${finlab_publish_options[@]}"; then
          :
        else
          finlab_publication_exit=$?
          if [[ "$finlab_publication_exit" == "75" ]]; then
            echo "[finlab] publication source check expired; keep original evidence/head, independent minute queue continues"
            return 0
          fi
          return "$finlab_publication_exit"
        fi
        if (( finlab_defer_scan )); then
          if ! systemctl start --no-block stockagent-d-cold-scan-retry.service; then
            echo "[finlab] cold release committed; scan intent retained for the existing retry timer" >&2
          fi
        fi
        # stockagent-data enrolls its own child environment. The audit runs
        # in this parent, so reuse the same unattended native-reader bootstrap.
        ensure_enrolled_wsl_identity "$finlab_repo_root"
        run_fintech_python "$finlab_repo_root/scripts/audit_finlab_research_cold.py"
      fi
    fi
}

# Minutes precede Tick. Both use the same account owner, quota and receipts;
# previously acquired Tick partitions supply local minutes without an API call.
# Run minutes before expensive research derivation/publication, so available
# account bandwidth does not wait behind those local computations. Residual
# Tick follows minutes, then research consumes the acquired inputs. A fresh
# local selection recheck closes the gap between the last sync receipt and
# this request boundary.
# Minutes reserve 50 MB independently of Tick's future-work reserve. During
# the configured last hour before reset, both local floors become zero;
# official quota and due general work still own admission on every boundary.
finlab_minute_succeeded=0
finlab_minute_cleared=false
finlab_acquire_minutes() {
  if [[ "$finlab_state" == "pass_complete" ]]; then
    if finlab_general_status="$(
      run_fintech_python "$finlab_repo_root/scripts/download_finlab_history.py" pending \
        --refresh-days "${FINLAB_SYNC_REFRESH_DAYS:-1}"
    )"; then
      finlab_tick_allowed="$(run_fintech_python -c \
        'import json,sys; p=json.loads(sys.argv[1]); print(str(p.get("minute_residual_allowed", p.get("supplemental_allowed", False))).lower())' \
        "$finlab_general_status")"
      if [[ "$finlab_tick_allowed" == "true" ]]; then
        # Do not initialize an SDK pool or rebuild the partition index merely
        # to rediscover an already full disk. General/research work is
        # independent and must retain its opportunity to make progress.
        if run_fintech_python "$finlab_repo_root/scripts/check_finlab_refresh_due.py" --intraday-disk-only; then
          :
        else
          finlab_disk_exit=$?
          if [[ "$finlab_disk_exit" == "1" ]]; then
            echo "[finlab] intraday disk reserve reached; no pool, provider call or partition scan started"
            return 0
          fi
          return "$finlab_disk_exit"
        fi
        finlab_tick_reserve_mb="$(run_fintech_python -c \
          'import json,os,sys; from dotenv import dotenv_values; status=json.loads(sys.argv[1]); configured=os.environ.get("FINLAB_TICK_QUOTA_RESERVE_MB") or dotenv_values(".env").get("FINLAB_TICK_QUOTA_RESERVE_MB"); print(max(float(status.get("scheduled_reserve_mb",500)), float(configured) if configured else 50))' \
          "$finlab_general_status")"
        finlab_minute_succeeded=0
        finlab_minute_cleared=false
        for ((finlab_intraday_pass=1; finlab_intraday_pass<=finlab_max_intraday_passes; finlab_intraday_pass++)); do
          if timeout --signal=TERM --kill-after=10s 1200s \
            "$finlab_python_bin" "$finlab_repo_root/scripts/download_finlab_market_intraday.py" \
              --kind tw_minute \
              --limit "${FINLAB_MINUTE_PARTITIONS_PER_RUN:-$finlab_minute_default_limit}" \
              --sync-lock-fd 9 \
              --max-run-seconds 1140; then
            finlab_minute_succeeded=1
          else
            finlab_minute_succeeded=0
            echo "[finlab] minute pass incomplete; keeping its cursor for recovery; Tick deferred" >&2
            break
          fi
          finlab_minute_result="$(run_fintech_python -c \
            'import json; from pathlib import Path; p=json.loads(Path("data_finlab/intraday/market_status.json").read_text()); priority=p.get("minute_priority",{}); print(p.get("state", "unverified").split(";", 1)[0], str(p.get("active_kind")=="tw_minute" and priority.get("tick_residual_allowed") is True and p.get("state") not in {"running","interrupted","quota_unknown","authentication_failed","waiting_required_general_data","disk_reserve_reached","quota_margin_reached","quota_exhausted","opening_window_yield"}).lower(), str(priority.get("actionable_known_window_partitions", priority.get("pending_known_window_partitions",0))>0 or priority.get("due_publication_rechecks",0)>0).lower())')"
          read -r finlab_minute_state finlab_minute_cleared finlab_minute_actionable <<< "$finlab_minute_result"
          if [[ "$finlab_minute_cleared" == "true" ]]; then
            break
          fi
          if [[ "$finlab_minute_state" != "batch_limit" && "$finlab_minute_state" != "run_time_budget_reached" ]] &&
             ! [[ "$finlab_minute_state" == "waiting_older_publication" && "$finlab_minute_actionable" == "true" ]]; then
            break  # Due general work, real quota/source/disk waits must yield.
          fi
          echo "[finlab] continuing minute pass under the same account owner ($finlab_intraday_pass/$finlab_max_intraday_passes)"
        done
      else
          echo "[finlab] minutes and Tick deferred: actionable general acquisition remains"
      fi
    else
      echo "[finlab] Tick deferred: general-work inventory is unverified" >&2
    fi
  else
    echo "[finlab] Tick deferred: general history sweep state=$finlab_state"
  fi
}
finlab_acquire_minutes

if [[ "$finlab_minute_succeeded" == "1" && "$finlab_minute_cleared" == "true" ]]; then
  # Tick's own per-dispatch checks revalidate due minutes/general work. The
  # bounded pool, disk guard, quota reserve and 1,140-second watchdog keep
  # their original authority.
  if ! timeout --signal=TERM --kill-after=10s 1200s \
      "$finlab_python_bin" "$finlab_repo_root/scripts/download_finlab_market_intraday.py" \
        --kind tw_tick --limit "${FINLAB_INTRADAY_PARTITIONS_PER_RUN:-$finlab_tick_default_limit}" \
        --sync-lock-fd 9 --max-run-seconds 1140 --reserve-mb "$finlab_tick_reserve_mb"; then
    echo "[finlab] residual Tick pass incomplete; next invocation starts with minutes" >&2
  fi
else
  echo "[finlab] minute history / publication rechecks have priority; Tick deferred"
fi

# Build/package only after the account's acquisition opportunities. A long
# local verification must not let minutes become due again before Tick even
# starts. Expected dependency contention still defers this branch; unexpected
# source/hash/permission failures retain their original nonzero exit/evidence.
if [[ -f "$finlab_repo_root/artifacts/research_features/tw_public_research_all_2014_v3.parquet" ]]; then
  if run_fintech_python "$finlab_repo_root/scripts/finlab_release_gate.py"; then
    finlab_refresh_research
  else
    echo "[finlab] catalog not current; no derived rebuild, private package, or cold publication"
  fi
else
  echo "[finlab] research base is absent; raw acquisition succeeded, overlay deferred"
fi
