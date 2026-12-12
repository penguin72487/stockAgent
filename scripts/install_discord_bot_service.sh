#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVICE_NAME="stockagent-discord-bot.service"
MAINTENANCE_SERVICE_NAME="stockagent-discord-artifact-maintenance.service"
MAINTENANCE_TIMER_NAME="stockagent-discord-artifact-maintenance.timer"
MAINTENANCE_PATH_NAME="stockagent-discord-artifact-maintenance.path"
RETRY_SERVICE_NAME="stockagent-discord-artifact-retry.service"
RETRY_TIMER_NAME="stockagent-discord-artifact-retry.timer"
PRIORITY_SOURCE_SERVICE_NAME="stockagent-tw-day-trade-priority-source.service"
POSTCLOSE_CACHE_SERVICE_NAME="stockagent-discord-postclose-cache.service"
HEAVY_DATA_SLICE_NAME="stockagent-heavy-data.slice"
START_NOW=true
RETRY_ONLY=false
OPENING_AUDIT_ONLY=false
SIGNAL_PHASE_AUDIT_ONLY=false
OPENING_AUDIT_SERVICE_NAME="stockagent-tw-opening-audit.service"
OPENING_AUDIT_TIMER_NAME="stockagent-tw-opening-audit.timer"
QUOTE_PHASE_SERVICE_NAME="stockagent-tw-quote-phase-benchmark.service"
QUOTE_PHASE_TIMER_NAME="stockagent-tw-quote-phase-benchmark.timer"
OPENING_BROWSER_SERVICE_NAME="stockagent-tw-opening-browser.service"
OPENING_BROWSER_TIMER_NAME="stockagent-tw-opening-browser.timer"
SIGNAL_PHASE_SERVICE_NAME="stockagent-tw-signal-phase-observer@.service"
signal_phase_timers=(stockagent-tw-signal-phase-{close,rollover,preopen,futures_preopen,opening}.timer)

for option in "$@"; do
  case "$option" in
    --no-start) START_NOW=false ;;
    --retry-only) RETRY_ONLY=true ;;
    --opening-audit-only) OPENING_AUDIT_ONLY=true ;;
    --signal-phase-audit-only) SIGNAL_PHASE_AUDIT_ONLY=true ;;
    *) echo "Usage: sudo bash scripts/install_discord_bot_service.sh [--no-start] [--retry-only | --opening-audit-only | --signal-phase-audit-only]" >&2; exit 2 ;;
  esac
done
if (( EUID != 0 )); then
  echo "[discord-service] root privileges are required" >&2
  exit 2
fi
if [[ "$OPENING_AUDIT_ONLY" == true && "$RETRY_ONLY" == true ]] ||
   [[ "$SIGNAL_PHASE_AUDIT_ONLY" == true && ( "$OPENING_AUDIT_ONLY" == true || "$RETRY_ONLY" == true ) ]]; then
  echo "[discord-service] select one scoped installer" >&2
  exit 2
fi
unit_names=("$SERVICE_NAME" "$MAINTENANCE_SERVICE_NAME" "$MAINTENANCE_TIMER_NAME" "$MAINTENANCE_PATH_NAME" "$RETRY_SERVICE_NAME" "$RETRY_TIMER_NAME" "$PRIORITY_SOURCE_SERVICE_NAME" "$POSTCLOSE_CACHE_SERVICE_NAME" "$HEAVY_DATA_SLICE_NAME" "$OPENING_AUDIT_SERVICE_NAME" "$OPENING_AUDIT_TIMER_NAME" "$QUOTE_PHASE_SERVICE_NAME" "$QUOTE_PHASE_TIMER_NAME" "$OPENING_BROWSER_SERVICE_NAME" "$OPENING_BROWSER_TIMER_NAME")
unit_names+=("$SIGNAL_PHASE_SERVICE_NAME" "${signal_phase_timers[@]}")
if [[ "$RETRY_ONLY" == true ]]; then
  # The priority-source unit is only a scoped wakeup supervisor for the
  # existing data owner. Do not rewrite/restart Gateway, market, full-history
  # or canonical collector units, nor hide a failed inotify path.
  unit_names=("$RETRY_SERVICE_NAME" "$RETRY_TIMER_NAME" "$PRIORITY_SOURCE_SERVICE_NAME" "$POSTCLOSE_CACHE_SERVICE_NAME")
fi
if [[ "$OPENING_AUDIT_ONLY" == true ]]; then
  unit_names=("$OPENING_AUDIT_SERVICE_NAME" "$OPENING_AUDIT_TIMER_NAME" "$QUOTE_PHASE_SERVICE_NAME" "$QUOTE_PHASE_TIMER_NAME" "$OPENING_BROWSER_SERVICE_NAME" "$OPENING_BROWSER_TIMER_NAME")
fi
if [[ "$SIGNAL_PHASE_AUDIT_ONLY" == true ]]; then
  unit_names=("$SIGNAL_PHASE_SERVICE_NAME" "${signal_phase_timers[@]}")
fi
for unit_name in "${unit_names[@]}"; do
  if [[ ! -f "$REPO_ROOT/deploy/systemd/$unit_name.in" ]]; then
    echo "[discord-service] unit template is missing: $unit_name.in" >&2
    exit 2
  fi
done
if [[ "$SIGNAL_PHASE_AUDIT_ONLY" != true && ! -f "$REPO_ROOT/services/discord_bot/.env" ]]; then
  echo "[discord-service] Discord env file is missing" >&2
  exit 2
fi

SERVICE_USER="${STOCKAGENT_DISCORD_SERVICE_USER:-$(stat -c '%U' "$REPO_ROOT")}"
if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  echo "[discord-service] unknown service user: $SERVICE_USER" >&2
  exit 2
fi
SERVICE_GROUP="$(id -gn "$SERVICE_USER")"
SERVICE_HOME="$(getent passwd "$SERVICE_USER" | cut -d: -f6)"
if [[ -z "$SERVICE_HOME" ]]; then
  echo "[discord-service] cannot resolve service home" >&2
  exit 2
fi

escape_replacement() {
  printf '%s' "$1" | sed 's/[&|\\]/\\&/g'
}

rendered_dir="$(mktemp -d)"
trap 'rm -rf -- "$rendered_dir"' EXIT
rendered_units=()
for unit_name in "${unit_names[@]}"; do
  sed \
    -e "s|@REPO_ROOT@|$(escape_replacement "$REPO_ROOT")|g" \
    -e "s|@SERVICE_USER@|$(escape_replacement "$SERVICE_USER")|g" \
    -e "s|@SERVICE_GROUP@|$(escape_replacement "$SERVICE_GROUP")|g" \
    -e "s|@SERVICE_HOME@|$(escape_replacement "$SERVICE_HOME")|g" \
    "$REPO_ROOT/deploy/systemd/$unit_name.in" > "$rendered_dir/$unit_name"
  rendered_units+=("$rendered_dir/$unit_name")
done

systemd-analyze verify "${rendered_units[@]}"
for unit_name in "${unit_names[@]}"; do
  install -m 0644 "$rendered_dir/$unit_name" "/etc/systemd/system/$unit_name"
done
if [[ "$SIGNAL_PHASE_AUDIT_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable "${signal_phase_timers[@]}"
  if [[ "$START_NOW" == true ]]; then
    systemctl start "${signal_phase_timers[@]}"
  fi
  echo "[discord-service] scoped_signal_phase_audit_install=true gateway_restarted=false engine_restarted=false"
  exit 0
fi
if [[ "$OPENING_AUDIT_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable "$OPENING_AUDIT_TIMER_NAME" "$QUOTE_PHASE_TIMER_NAME" "$OPENING_BROWSER_TIMER_NAME"
  if [[ "$START_NOW" == true ]]; then
    systemctl start "$OPENING_AUDIT_TIMER_NAME"
    systemctl start "$QUOTE_PHASE_TIMER_NAME"
    systemctl start "$OPENING_BROWSER_TIMER_NAME"
  fi
  echo "[discord-service] scoped_opening_audit_install=true gateway_restarted=false engine_restarted=false"
  exit 0
fi
if [[ "$RETRY_ONLY" == true ]]; then
  systemctl daemon-reload
  systemctl enable "$RETRY_TIMER_NAME"
  if [[ "$START_NOW" == true ]]; then
    systemctl restart "$RETRY_TIMER_NAME"
  fi
  echo "[discord-service] scoped_retry_install=true gateway_restarted=false path_restarted=false"
  exit 0
fi
chmod 0600 "$REPO_ROOT/services/discord_bot/.env"
chmod 0755 \
  "$REPO_ROOT/scripts/run_discord_bot.sh" \
  "$REPO_ROOT/scripts/run_discord_artifact_maintenance.sh" \
  "$REPO_ROOT/scripts/run_discord_artifact_maintenance.py"
systemctl daemon-reload
systemctl enable "$SERVICE_NAME" "$MAINTENANCE_TIMER_NAME" "$MAINTENANCE_PATH_NAME" "$RETRY_TIMER_NAME" "$OPENING_AUDIT_TIMER_NAME" "$QUOTE_PHASE_TIMER_NAME" "$OPENING_BROWSER_TIMER_NAME" "${signal_phase_timers[@]}"
if [[ "$START_NOW" == true ]]; then
  systemctl restart "$SERVICE_NAME"
  systemctl start "$MAINTENANCE_TIMER_NAME"
  systemctl start "$RETRY_TIMER_NAME"
  systemctl start "$OPENING_AUDIT_TIMER_NAME"
  systemctl start "$QUOTE_PHASE_TIMER_NAME"
  systemctl start "$OPENING_BROWSER_TIMER_NAME"
  systemctl start "${signal_phase_timers[@]}"
  systemctl restart "$MAINTENANCE_PATH_NAME"
fi
echo "[discord-service] installed=/etc/systemd/system/$SERVICE_NAME enabled=$(systemctl is-enabled "$SERVICE_NAME")"
echo "[discord-service] maintenance_service=/etc/systemd/system/$MAINTENANCE_SERVICE_NAME"
echo "[discord-service] maintenance_timer=/etc/systemd/system/$MAINTENANCE_TIMER_NAME enabled=$(systemctl is-enabled "$MAINTENANCE_TIMER_NAME")"
echo "[discord-service] maintenance_path=/etc/systemd/system/$MAINTENANCE_PATH_NAME enabled=$(systemctl is-enabled "$MAINTENANCE_PATH_NAME")"
echo "[discord-service] retry_timer=/etc/systemd/system/$RETRY_TIMER_NAME enabled=$(systemctl is-enabled "$RETRY_TIMER_NAME")"
echo "[discord-service] postclose_cache_service=/etc/systemd/system/$POSTCLOSE_CACHE_SERVICE_NAME"
if [[ "$START_NOW" == true ]]; then
  echo "[discord-service] active=$(systemctl is-active "$SERVICE_NAME")"
  echo "[discord-service] timer_active=$(systemctl is-active "$MAINTENANCE_TIMER_NAME")"
  echo "[discord-service] path_active=$(systemctl is-active "$MAINTENANCE_PATH_NAME")"
fi
