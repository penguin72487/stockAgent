#!/usr/bin/env bash
# Configure only the input of the existing native paper-engine launcher.
# A daemon-reload is not a restart. Leave active jobs and trading state alone.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
[[ "$EUID" == 0 && "$repo" == /root/stockAgent ]] || exit 2
unit=stockagent-tw-day-trade-simulation.service
library=/usr/local/lib/stockagent-daytrade-env
drop=/etc/systemd/system/stockagent-tw-day-trade-simulation.service.d
[[ ! -L "$library" && ! -L "$drop" && -d "$drop" ]] || exit 2
if [[ -d "$library" ]]; then [[ "$(stat -c '%u:%a' "$library")" == 0:755 ]] || exit 2; fi
tmp="$(mktemp -d)"
trap 'rm -f -- "$tmp/46-role-env-view.conf"; rmdir -- "$tmp"' EXIT
sed "s@__REPO_ROOT__@$repo@g" "$repo/deploy/systemd/stockagent-tw-day-trade-env-view.conf.in" > "$tmp/46-role-env-view.conf"
if [[ -e "$drop/46-role-env-view.conf" || -L "$drop/46-role-env-view.conf" ]]; then
  [[ ! -L "$drop/46-role-env-view.conf" ]] && cmp -s "$tmp/46-role-env-view.conf" "$drop/46-role-env-view.conf" || exit 2
fi
install -d -m755 "$library"
for name in prepare_tw_day_trade_env_view.sh tw_day_trade_legacy_env_bridge.sh service_env_data.sh; do
  bash -n "$repo/scripts/$name"
  if [[ -e "$library/$name" || -L "$library/$name" ]]; then
    [[ ! -L "$library/$name" ]] && cmp -s "$repo/scripts/$name" "$library/$name" || exit 2
  else
    install -m0444 "$repo/scripts/$name" "$library/$name"
  fi
done
install -m0644 "$tmp/46-role-env-view.conf" "$drop/46-role-env-view.conf"
systemctl daemon-reload
systemctl show "$unit" --property=ExecStartPre --value | grep -Fq "$library/prepare_tw_day_trade_env_view.sh"
