#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
service_name="stockagent-tw-public-official-catalogs.service"
timer_name="stockagent-tw-public-official-catalogs.timer"
if (( EUID != 0 )); then
  echo "[tw-public-catalogs] root privileges are required" >&2
  exit 2
fi

rendered_dir="$(mktemp -d)"
trap 'rm -r -- "$rendered_dir"' EXIT
install -d -m 0700 "$repo_root/artifacts/data_refresh/tw_public/etf-filings/financial-statements" \
  "$repo_root/artifacts/data_refresh/tw_public/etf-filings/association-quarterly" \
  "$repo_root/artifacts/data_refresh/tw_public/rate-limits"
escaped_repo_root="$(printf '%s' "$repo_root" | sed 's/[&|\\]/\\&/g')"
units=("$service_name" "$timer_name" stockagent-tw-etf-financial-statements.service stockagent-tw-public-etf-history.service stockagent-tw-public-etf-history.timer)
for unit in "${units[@]}"; do
  sed "s|__REPO_ROOT__|$escaped_repo_root|g" \
    "$repo_root/deploy/systemd/$unit.in" > "$rendered_dir/$unit"
done
systemd-analyze verify "$rendered_dir/"*.service "$rendered_dir/"*.timer
for unit in "${units[@]}"; do
  install -m 0644 "$rendered_dir/$unit" "/etc/systemd/system/$unit"
done
systemctl daemon-reload
systemctl enable --now "$timer_name" stockagent-tw-public-etf-history.timer
echo "[tw-public-catalogs] timer=$timer_name state=$(systemctl is-active "$timer_name")"
