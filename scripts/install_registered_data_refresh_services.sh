#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
service_user="${DATA_REFRESH_SERVICE_USER:-}"
if [[ -z "$service_user" ]]; then
  service_user="$(stat -c '%U' "$repo_root")"
fi
if (( EUID != 0 )); then
  echo "[registered-data] root privileges are required" >&2
  exit 2
fi
if ! id "$service_user" >/dev/null 2>&1; then
  echo "[registered-data] unknown service user: $service_user" >&2
  exit 2
fi
service_group="$(id -gn "$service_user")"
service_home="$(getent passwd "$service_user" | cut -d: -f6)"

escape_replacement() {
  printf '%s' "$1" | sed 's/[&|\\]/\\&/g'
}

units=(
  stockagent.slice
  stockagent-heavy-data.slice
  stockagent-finmind-free.service
  stockagent-finmind-complement.service
  stockagent-finmind-sponsor.service
  stockagent-finmind-quota-snapshot.service
  stockagent-finmind-local-eta.service
  stockagent-finmind-quota-snapshot.timer
  stockagent-finmind-source-audit.service
  stockagent-finmind-source-audit.timer
  stockagent-downloader-function-audit.service
  stockagent-downloader-function-audit.timer
  stockagent-finmind-announcements.service
  stockagent-finmind-announcements.timer
  stockagent-crypto-training-refresh.service
  stockagent-crypto-training-refresh.timer
  stockagent-registered-data-daily.service
  stockagent-registered-data-daily.timer
  stockagent-registered-data-crypto-daily.service
  stockagent-registered-data-crypto-daily.timer
  stockagent-registered-data-intraday.service
  stockagent-registered-data-intraday.timer
  stockagent-registered-data-features.service
  stockagent-registered-data-features.timer
  stockagent-registered-data-backfill.service
  stockagent-registered-data-backfill.timer
  stockagent-wsl-backfill-memory-reclaim.service
  stockagent-wsl-backfill-memory-reclaim.timer
  stockagent-binance-public-archive.service
  stockagent-binance-public-archive.timer
  stockagent-taifex-auxiliary-daily.service
  stockagent-taifex-auxiliary-daily.timer
  stockagent-taifex-public-history.service
  stockagent-taifex-public-history.timer
  stockagent-taifex-rules.service
  stockagent-taifex-rules.timer
  stockagent-keyed-public-catalogs.service
  stockagent-keyed-public-catalogs.timer
  stockagent-public-economic-history.service
  stockagent-public-economic-history.timer
  stockagent-openbb-public-priority.service
  stockagent-openbb-public-priority.timer
)
if [[ "${1:-}" == "resource-slices-only" ]]; then
  units=(stockagent.slice stockagent-heavy-data.slice)
elif [[ "${1:-}" == "features-only" ]]; then
  # A targeted deployment must not reinstall unrelated dirty service templates
  # or start the large daily/backfill jobs during a live market window.
  units=(
    stockagent-registered-data-features.service
    stockagent-registered-data-features.timer
  )
elif [[ "${1:-}" == "crypto-training-only" ]]; then
  units=(
    stockagent-crypto-training-refresh.service
    stockagent-crypto-training-refresh.timer
  )
elif [[ "${1:-}" == "intraday-timer-only" ]]; then
  # Repair the recurring trigger without replacing a running downloader or
  # reinstalling unrelated, possibly dirty service templates.
  units=(stockagent-registered-data-intraday.timer)
elif [[ "${1:-}" == "crypto-daily-only" ]]; then
  units=(stockagent-registered-data-crypto-daily.service stockagent-registered-data-crypto-daily.timer)
elif [[ "${1:-}" == "finlab-timer-only" ]]; then
  # Rearm the FinLab dispatch clock without replacing an existing worker,
  # quota observer, resource slice, or any other dirty service template.
  units=(stockagent-finlab-local-refresh.timer)
elif [[ "${1:-}" == "finlab-observation-only" ]]; then
  units=(stockagent-finlab-quota-snapshot.service stockagent-finlab-quota-snapshot.timer
         stockagent-finlab-workload.service stockagent-finlab-workload.timer)
elif [[ "${1:-}" == "finlab-only" ]]; then
  # Account sampling and local metering run independently of the downloader.
  units=(
    stockagent-finlab-local-refresh.service
    stockagent-finlab-local-refresh.timer
    stockagent-finlab-quota-snapshot.service
    stockagent-finlab-quota-snapshot.timer
    stockagent-finlab-workload.service
    stockagent-finlab-workload.timer
  )
elif [[ "${1:-}" == "finmind-observation-only" ]]; then
  units=(stockagent-finmind-quota-snapshot.service stockagent-finmind-quota-snapshot.timer
         stockagent-finmind-local-eta.service)
elif [[ "${1:-}" == "finmind-only" ]]; then
  units=(stockagent-finmind-free.service stockagent-finmind-complement.service stockagent-finmind-sponsor.service
         stockagent-finmind-local-eta.service
         stockagent-finmind-quota-snapshot.service stockagent-finmind-quota-snapshot.timer
         stockagent-finmind-source-audit.service stockagent-finmind-source-audit.timer
         stockagent-finmind-announcements.service stockagent-finmind-announcements.timer)
elif [[ "${1:-}" == "finmind-announcements-only" ]]; then
  units=(stockagent-finmind-announcements.service stockagent-finmind-announcements.timer)
elif [[ "${1:-}" == "downloader-audit-only" ]]; then
  units=(stockagent-downloader-function-audit.service stockagent-downloader-function-audit.timer)
elif [[ "${1:-}" == "taifex-rules-only" ]]; then
  units=(stockagent-taifex-rules.service stockagent-taifex-rules.timer)
elif [[ "${1:-}" == "keyed-public-catalogs-only" ]]; then
  units=(stockagent-keyed-public-catalogs.service stockagent-keyed-public-catalogs.timer)
elif [[ "${1:-}" == "public-economic-only" ]]; then
  units=(stockagent-public-economic-history.service stockagent-public-economic-history.timer
         stockagent-openbb-public-priority.service stockagent-openbb-public-priority.timer)
elif [[ $# -gt 0 ]]; then
  echo "usage: $0 [resource-slices-only|features-only|crypto-training-only|intraday-timer-only|crypto-daily-only|finlab-timer-only|finlab-observation-only|finlab-only|finmind-observation-only|finmind-only|finmind-announcements-only|downloader-audit-only|taifex-rules-only|keyed-public-catalogs-only|public-economic-only]" >&2
  exit 2
fi
temporary_dir="$(mktemp -d)"
trap 'rm -rf "$temporary_dir"' EXIT
for unit in "${units[@]}"; do
  template="$repo_root/deploy/systemd/${unit}.in"
  target="$temporary_dir/$unit"
  sed \
    -e "s|@REPO_ROOT@|$(escape_replacement "$repo_root")|g" \
    -e "s|@SERVICE_USER@|$(escape_replacement "$service_user")|g" \
    -e "s|@SERVICE_GROUP@|$(escape_replacement "$service_group")|g" \
    -e "s|@SERVICE_HOME@|$(escape_replacement "$service_home")|g" \
    "$template" > "$target"
done

verify_units=("$temporary_dir"/*)
if [[ "${1:-}" == "finlab-only" || "${1:-}" == "finlab-timer-only" || $# -eq 0 ]]; then
  # Bash parses loops incrementally during execution. Catch a syntax error
  # before installing the timer or starting a multi-hour account download.
  bash -n "$repo_root/scripts/run_finlab_refresh.sh"
  bash -n "$repo_root/scripts/run_finlab_refresh_frozen.sh"
fi
if [[ "${1:-}" == "finmind-only" || $# -eq 0 ]]; then
  bash -n "$repo_root/scripts/run_finmind_free.sh"
  bash -n "$repo_root/scripts/run_finmind_complement.sh"
  bash -n "$repo_root/scripts/run_finmind_sponsor.sh"
fi
systemd-analyze verify "${verify_units[@]}"
install -m 0644 "$temporary_dir"/* /etc/systemd/system/
if [[ "${1:-}" == "finmind-observation-only" ]]; then
  systemctl daemon-reload
  systemctl enable --now stockagent-finmind-quota-snapshot.timer
  exit 0
fi
if [[ "${1:-}" == "downloader-audit-only" ]]; then
  systemctl daemon-reload
  systemctl enable --now stockagent-downloader-function-audit.timer
  exit 0
fi
if [[ "${1:-}" != "resource-slices-only" && "${1:-}" != "intraday-timer-only" && "${1:-}" != "crypto-daily-only" && "${1:-}" != "finlab-timer-only" && "${1:-}" != "finlab-observation-only" && "${1:-}" != "finmind-announcements-only" && "${1:-}" != "taifex-rules-only" && "${1:-}" != "keyed-public-catalogs-only" && "${1:-}" != "public-economic-only" ]]; then
  chmod 0755 \
    "$repo_root/scripts/check_outside_tw_opening_resource_window.py" \
    "$repo_root/scripts/run_outside_tw_opening_resource_window.sh" \
    "$repo_root/scripts/run_registered_data_refresh.sh" \
    "$repo_root/scripts/run_finlab_refresh.sh" \
    "$repo_root/scripts/run_finlab_refresh_frozen.sh" \
    "$repo_root/scripts/run_downloader_with_release.sh" \
    "$repo_root/scripts/run_binance_public_archive.sh" \
    "$repo_root/scripts/run_taifex_auxiliary_daily.sh" \
    "$repo_root/scripts/run_taifex_public_history.sh"
fi
systemctl daemon-reload
if [[ "${1:-}" == "crypto-daily-only" ]]; then
  systemctl enable --now stockagent-registered-data-crypto-daily.timer
  exit 0
fi
if [[ "${1:-}" == "resource-slices-only" ]]; then
  echo "[registered-data] parent/data scheduling weights installed; existing memory limits retained"
  exit 0
fi
if [[ "${1:-}" == "public-economic-only" ]]; then
  systemctl enable --now stockagent-public-economic-history.timer stockagent-openbb-public-priority.timer
  echo "[registered-data] economic history and canonical OpenBB planner timers enabled; trading services untouched"
  exit 0
fi
if [[ "${1:-}" == "keyed-public-catalogs-only" ]]; then
  systemctl enable --now stockagent-keyed-public-catalogs.timer
  echo "[registered-data] bounded catalog timer enabled; global bulk and trading services left untouched"
  exit 0
fi
if [[ "${1:-}" == "taifex-rules-only" ]]; then
  systemctl enable --now stockagent-taifex-rules.timer
  echo "[registered-data] TAIFEX rule archive timer enabled; trading services left untouched"
  exit 0
fi
if [[ "${1:-}" == "finmind-announcements-only" ]]; then
  systemctl enable --now stockagent-finmind-announcements.timer
  echo "[registered-data] FinMind announcement timer enabled; data workers left untouched"
  exit 0
fi
if [[ "${1:-}" == "features-only" ]]; then
  systemctl enable --now stockagent-registered-data-features.timer
  echo "[registered-data] crypto feature timer enabled; existing jobs left untouched"
  exit 0
fi
if [[ "${1:-}" == "crypto-training-only" ]]; then
  systemctl enable --now stockagent-crypto-training-refresh.timer
  echo "[registered-data] crypto training refresh timer enabled; current writers left untouched"
  exit 0
fi
if [[ "${1:-}" == "intraday-timer-only" ]]; then
  systemctl enable stockagent-registered-data-intraday.timer
  # enable --now leaves an already-active but elapsed timer unchanged.
  systemctl restart stockagent-registered-data-intraday.timer
  timer_substate="$(systemctl show stockagent-registered-data-intraday.timer -p SubState --value)"
  if [[ "$timer_substate" == "elapsed" ]]; then
    echo "[registered-data] intraday timer remains elapsed after restart" >&2
    exit 1
  fi
  echo "[registered-data] intraday timer rearmed; other units and running jobs left untouched"
  exit 0
fi
if [[ "${1:-}" == "finlab-timer-only" ]]; then
  systemctl enable stockagent-finlab-local-refresh.timer
  systemctl restart stockagent-finlab-local-refresh.timer
  timer_substate="$(systemctl show stockagent-finlab-local-refresh.timer -p SubState --value)"
  if [[ "$timer_substate" == "elapsed" ]]; then
    echo "[registered-data] FinLab timer remains elapsed after restart" >&2
    exit 1
  fi
  echo "[registered-data] FinLab timer rearmed; worker and other units left untouched"
  exit 0
fi
if [[ "${1:-}" == "finlab-only" || "${1:-}" == "finlab-observation-only" ]]; then
  systemctl enable --now stockagent-finlab-quota-snapshot.timer stockagent-finlab-workload.timer
  if [[ "$1" == "finlab-only" ]]; then
    systemctl enable --now stockagent-finlab-local-refresh.timer
  fi
  echo "[registered-data] FinLab quota and local workload timers enabled"
  exit 0
fi
if [[ "${1:-}" == "finmind-only" ]]; then
  systemctl enable --now stockagent-finmind-free.service stockagent-finmind-complement.service stockagent-finmind-sponsor.service stockagent-finmind-quota-snapshot.timer stockagent-finmind-source-audit.timer stockagent-finmind-announcements.timer
  echo "[registered-data] FinMind Free and Sponsor history services enabled"
  exit 0
fi
systemctl enable --now \
  stockagent-finmind-free.service \
  stockagent-finmind-complement.service \
  stockagent-finmind-sponsor.service \
  stockagent-finmind-quota-snapshot.timer \
  stockagent-finmind-source-audit.timer \
  stockagent-downloader-function-audit.timer \
  stockagent-finmind-announcements.timer \
  stockagent-crypto-training-refresh.timer \
  stockagent-registered-data-daily.timer \
  stockagent-registered-data-crypto-daily.timer \
  stockagent-registered-data-intraday.timer \
  stockagent-registered-data-features.timer \
  stockagent-registered-data-backfill.timer \
  stockagent-wsl-backfill-memory-reclaim.timer \
  stockagent-binance-public-archive.timer \
  stockagent-taifex-auxiliary-daily.timer \
  stockagent-taifex-public-history.timer \
  stockagent-taifex-rules.timer \
  stockagent-keyed-public-catalogs.timer \
  stockagent-public-economic-history.timer \
  stockagent-openbb-public-priority.timer

if [[ "${START_DATA_REFRESH_NOW:-1}" == "1" ]]; then
  systemctl start --no-block stockagent-registered-data-daily.service
  systemctl start --no-block stockagent-registered-data-intraday.service
  systemctl start --no-block stockagent-binance-public-archive.service
  systemctl start --no-block stockagent-taifex-auxiliary-daily.service
  systemctl start --no-block stockagent-taifex-public-history.service
  echo "[registered-data] timers enabled; current refreshes requested"
else
  echo "[registered-data] timers enabled; existing jobs left untouched"
fi
