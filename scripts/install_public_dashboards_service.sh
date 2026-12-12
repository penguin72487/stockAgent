#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
restart_gateway=true
gateway_only=false
reader_recovery_only=false
checkpoint_publisher_only=false
for argument in "$@"; do
    case "$argument" in
        "--no-restart") restart_gateway=false ;;
        "--gateway-only") gateway_only=true ;;
        "--reader-recovery-only") reader_recovery_only=true ;;
        "--checkpoint-publisher-only") checkpoint_publisher_only=true ;;
        *)
            echo "Usage: sudo bash scripts/install_public_dashboards_service.sh [--no-restart] [--gateway-only | --reader-recovery-only | --checkpoint-publisher-only]" >&2
            exit 2
            ;;
    esac
done
temporary_dir="$(mktemp -d)"
trap 'rm -rf "$temporary_dir"' EXIT

escaped_root="${repo_root//\\/\\\\}"
escaped_root="${escaped_root//&/\\&}"
units=(stockagent-public-dashboards.service)
if [[ "$checkpoint_publisher_only" == "true" ]]; then
    if [[ "$gateway_only" == "true" || "$reader_recovery_only" == "true" ]]; then exit 2; fi
    units=(stockagent-public-signal-shards.service stockagent-public-signal-shards.timer)
elif [[ "$reader_recovery_only" == "true" ]]; then
    units=(stockagent-public-signal-shards.service stockagent-public-signal-read-recovery.service)
elif [[ "$gateway_only" != "true" ]]; then
    units+=(stockagent-data-refresh-status-snapshot.service stockagent-data-refresh-status-snapshot.timer)
    units+=(stockagent-public-signal-shards.service stockagent-public-signal-shards.timer)
    units+=(stockagent-public-nightly-acceptance.service stockagent-public-nightly-acceptance.timer)
fi
unit_paths=()
for unit in "${units[@]}"; do
    template="$repo_root/deploy/systemd/${unit}.in"
    sed "s&__REPO_ROOT__&$escaped_root&g" "$template" > "$temporary_dir/$unit"
    unit_paths+=("$temporary_dir/$unit")
done
if [[ "$checkpoint_publisher_only" == "true" ]]; then
    # Qualify the write-only-to-derived-state publisher independently. Do not
    # restart the gateway or enroll a boot-wide restore as a side effect.
    systemd-analyze verify "${unit_paths[@]}"
    install -m 0644 "${unit_paths[@]}" /etc/systemd/system/
    systemctl daemon-reload
    systemctl enable --now stockagent-public-signal-shards.timer
    exit 0
elif [[ "$reader_recovery_only" == "true" ]]; then
    systemd-analyze verify "${unit_paths[@]}"
    install -m 0644 "${unit_paths[@]}" /etc/systemd/system/
    systemctl daemon-reload
    systemctl enable stockagent-public-signal-read-recovery.service
    exit 0
fi
chmod 0755 "$repo_root/scripts/wait_public_dashboard_ready.sh"
if [[ "$gateway_only" != "true" ]]; then
    mkdir -p "$repo_root/artifacts/live/data_monitor"
    chmod 0755 \
        "$repo_root/scripts/run_data_refresh_status_snapshot.sh" \
        "$repo_root/scripts/snapshot_data_refresh_services.py"
fi
systemd-analyze verify "${unit_paths[@]}"
install -m 0644 "${unit_paths[@]}" /etc/systemd/system/
systemctl daemon-reload
# Cold recovery has its own public acceptance/cutover; a general reinstall
# must not silently enable an unqualified checkpoint on an existing gateway.
if [[ "$gateway_only" != "true" ]]; then
    systemctl enable --now stockagent-data-refresh-status-snapshot.timer
    systemctl enable --now stockagent-public-signal-shards.timer
    systemctl enable --now stockagent-public-nightly-acceptance.timer
    systemctl start stockagent-data-refresh-status-snapshot.service
fi
systemctl enable stockagent-public-dashboards.service
if [[ "$restart_gateway" == "true" ]]; then
    systemctl restart stockagent-public-dashboards.service
fi
ready=false
for _attempt in $(seq 1 10); do
    if systemctl is-active --quiet stockagent-public-dashboards.service \
        && curl --fail --silent --show-error --max-time 5 \
            http://127.0.0.1:8770/healthz >/dev/null; then
        ready=true
        break
    fi
    sleep 1
done

if [[ "$ready" != "true" ]]; then
    journalctl --no-pager --unit stockagent-public-dashboards.service --lines 50
    echo "Public dashboard gateway did not become healthy within 10 seconds." >&2
    exit 1
fi
echo "stockagent-public-dashboards.service active; gateway=http://127.0.0.1:8770"
