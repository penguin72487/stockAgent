#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVICE_NAME="stockagent-tw-day-trade-simulation.service"
PREOPEN_TIMER="stockagent-tw-day-trade-preopen-gate.timer"
TIME_SYNC_TIMER="stockagent-time-sync-check.timer"
GUARDIAN_TIMER="stockagent-tw-day-trade-unattended-guardian.timer"
MINUTE_CURVE_TIMER="stockagent-tw-day-trade-minute-curves.timer"
MINUTE_CURVE_PATH="stockagent-tw-day-trade-minute-curves.path"
MULTI_BASIS_22_HISTORY_TIMER="stockagent-tw-day-trade-multi-basis-22-history.timer"
TIME_SYNC_ONLY=false
MINUTE_CURVES_ONLY=false
GUARDIAN_ONLY=false
FUTURES_PROBE_ONLY=false
FUTURES_PROBE_SERVICE="stockagent-tw-day-trade-preopen-gate@futures.service"
FUTURES_PROBE_TIMER="stockagent-tw-day-trade-preopen-gate@futures.timer"
for argument in "$@"; do
  case "$argument" in
    --time-sync-only) TIME_SYNC_ONLY=true ;;
    --minute-curves-only) MINUTE_CURVES_ONLY=true ;;
    --guardian-only) GUARDIAN_ONLY=true ;;
    --futures-probe-only) FUTURES_PROBE_ONLY=true ;;
    *) echo "Usage: sudo bash scripts/install_tw_day_trade_simulation_service.sh [--time-sync-only | --minute-curves-only | --guardian-only | --futures-probe-only]" >&2; exit 2 ;;
  esac
done
if [[ "$FUTURES_PROBE_ONLY" == true && ( "$TIME_SYNC_ONLY" == true || "$MINUTE_CURVES_ONLY" == true || "$GUARDIAN_ONLY" == true ) ]] ||
   [[ "$TIME_SYNC_ONLY" == true && "$MINUTE_CURVES_ONLY" == true ]] ||
   [[ "$GUARDIAN_ONLY" == true && ( "$TIME_SYNC_ONLY" == true || "$MINUTE_CURVES_ONLY" == true ) ]]; then
  echo "[tw-day-trade-service] choose only one scoped install" >&2
  exit 2
fi

if (( EUID != 0 )); then
  echo "[tw-day-trade-service] root privileges are required" >&2
  exit 2
fi

SERVICE_USER="${TW_DAY_TRADE_SERVICE_USER:-$(stat -c '%U' "$REPO_ROOT")}" 
SERVICE_GROUP="$(id -gn "$SERVICE_USER")"
SERVICE_HOME="$(getent passwd "$SERVICE_USER" | cut -d: -f6)"

escape_replacement() { printf '%s' "$1" | sed 's/[&|\\]/\\&/g'; }

temporary_dir="$(mktemp -d)"
trap 'rm -rf "$temporary_dir"' EXIT
units=(
  "$SERVICE_NAME"
  stockagent-tw-day-trade-preopen-gate.service
  "$PREOPEN_TIMER"
  "$FUTURES_PROBE_SERVICE"
  "$FUTURES_PROBE_TIMER"
  stockagent-time-sync-check.service
  "$TIME_SYNC_TIMER"
  stockagent-tw-day-trade-unattended-guardian.service
  "$GUARDIAN_TIMER"
  stockagent-tw-day-trade-minute-curves.service
  "$MINUTE_CURVE_TIMER"
  "$MINUTE_CURVE_PATH"
  stockagent-tw-day-trade-multi-basis-22-history.service
  "$MULTI_BASIS_22_HISTORY_TIMER"
)
if [[ "$TIME_SYNC_ONLY" == true ]]; then
  units=(stockagent-time-sync-check.service "$TIME_SYNC_TIMER")
elif [[ "$MINUTE_CURVES_ONLY" == true ]]; then
  units=(stockagent-tw-day-trade-minute-curves.service "$MINUTE_CURVE_TIMER" "$MINUTE_CURVE_PATH")
elif [[ "$GUARDIAN_ONLY" == true ]]; then
  units=("$GUARDIAN_TIMER")
elif [[ "$FUTURES_PROBE_ONLY" == true ]]; then
  units=("$FUTURES_PROBE_SERVICE" "$FUTURES_PROBE_TIMER")
fi
for unit in "${units[@]}"; do
  sed \
    -e "s|@REPO_ROOT@|$(escape_replacement "$REPO_ROOT")|g" \
    -e "s|@SERVICE_USER@|$(escape_replacement "$SERVICE_USER")|g" \
    -e "s|@SERVICE_GROUP@|$(escape_replacement "$SERVICE_GROUP")|g" \
    -e "s|@SERVICE_HOME@|$(escape_replacement "$SERVICE_HOME")|g" \
    "$REPO_ROOT/deploy/systemd/$unit.in" > "$temporary_dir/$unit"
done

systemd-analyze verify "${units[@]/#/$temporary_dir/}"
install -m 0644 "$temporary_dir"/* /etc/systemd/system/
if [[ "$FUTURES_PROBE_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable --now "$FUTURES_PROBE_TIMER"
  echo "[tw-day-trade-service] scoped_futures_readonly_probe=true trading_owners_restarted=false"
  exit 0
fi
if [[ "$GUARDIAN_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable "$GUARDIAN_TIMER"
  systemctl restart "$GUARDIAN_TIMER"
  echo "[tw-day-trade-service] scoped_guardian_timer_install=true trading_owners_restarted=false"
  exit 0
fi
if [[ "$TIME_SYNC_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable --now "$TIME_SYNC_TIMER"
  echo "[tw-day-trade-service] scoped_time_sync_install=true trading_owners_restarted=false"
  exit 0
fi
if [[ "$MINUTE_CURVES_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable --now "$MINUTE_CURVE_TIMER" "$MINUTE_CURVE_PATH"
  systemctl restart "$MINUTE_CURVE_TIMER" "$MINUTE_CURVE_PATH"
  echo "[tw-day-trade-service] scoped_minute_curves_install=true trading_owners_restarted=false"
  exit 0
fi
chmod 0755 \
  "$REPO_ROOT/scripts/check_tw_day_trade_preopen_readiness.py" \
  "$REPO_ROOT/scripts/run_tw_day_trade_preopen_gate.sh" \
  "$REPO_ROOT/scripts/check_stockagent_time_sync.py" \
  "$REPO_ROOT/scripts/run_stockagent_time_sync_check.sh" \
  "$REPO_ROOT/scripts/check_tw_day_trade_unattended_health.py" \
  "$REPO_ROOT/scripts/run_tw_day_trade_unattended_guardian.sh" \
  "$REPO_ROOT/scripts/maintain_tw_day_trade_minute_curves.py" \
  "$REPO_ROOT/scripts/run_tw_day_trade_minute_curve_maintenance.sh" \
  "$REPO_ROOT/scripts/deploy_tw_day_trade_multi_basis_22_history.py" \
  "$REPO_ROOT/scripts/run_tw_day_trade_multi_basis_22_history_deploy.sh"
systemctl daemon-reload
systemctl enable --now "$SERVICE_NAME"
systemctl enable --now "$PREOPEN_TIMER"
systemctl enable --now "$FUTURES_PROBE_TIMER"
systemctl enable --now "$TIME_SYNC_TIMER"
systemctl enable --now "$GUARDIAN_TIMER"
systemctl enable --now "$MINUTE_CURVE_TIMER"
systemctl enable --now "$MINUTE_CURVE_PATH"
systemctl enable --now "$MULTI_BASIS_22_HISTORY_TIMER"
echo "[tw-day-trade-service] service_active=$(systemctl is-active "$SERVICE_NAME") preopen_timer_active=$(systemctl is-active "$PREOPEN_TIMER") time_sync_timer_active=$(systemctl is-active "$TIME_SYNC_TIMER") guardian_timer_active=$(systemctl is-active "$GUARDIAN_TIMER") minute_curve_timer_active=$(systemctl is-active "$MINUTE_CURVE_TIMER") minute_curve_path_active=$(systemctl is-active "$MINUTE_CURVE_PATH") multi_basis_22_history_timer_active=$(systemctl is-active "$MULTI_BASIS_22_HISTORY_TIMER")"
