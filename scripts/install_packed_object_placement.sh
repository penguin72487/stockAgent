#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
temporary="$(mktemp -d)"
trap 'rm -f -- "$temporary/stockagent-packed-object-placement.service" "$temporary/stockagent-packed-object-placement.timer"; rmdir -- "$temporary"' EXIT
escaped_root="${repo_root//\\/\\\\}"
escaped_root="${escaped_root//&/\\&}"
for unit in stockagent-packed-object-placement.service stockagent-packed-object-placement.timer; do
  sed "s&__REPO_ROOT__&$escaped_root&g" "$repo_root/deploy/systemd/$unit.in" > "$temporary/$unit"
done
systemd-analyze verify "$temporary/stockagent-packed-object-placement.service" "$temporary/stockagent-packed-object-placement.timer"
install -d -m 0755 /etc/stockagent
source "$repo_root/scripts/runtime_env.sh"
run_fintech_python "$repo_root/scripts/run_packed_object_placement.py" --apply --adopt-cold-residency
install -m 0644 "$temporary/stockagent-packed-object-placement.service" /etc/systemd/system/stockagent-packed-object-placement.service
install -m 0644 "$temporary/stockagent-packed-object-placement.timer" /etc/systemd/system/stockagent-packed-object-placement.timer
systemctl daemon-reload
systemctl enable --now stockagent-packed-object-placement.timer
systemctl is-active --quiet stockagent-packed-object-placement.timer
printf '%s\n' 'D cold residency enabled. The placement timer returns registered E archives to D.'
