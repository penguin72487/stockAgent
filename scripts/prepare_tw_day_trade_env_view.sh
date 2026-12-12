#!/usr/bin/env bash
# ExecStartPre: select a non-secret input for the actual pinned supervisor.
# Do not render/copy any credentials. Both old and new launchers check the same
# regular file interface; only the legacy subshell sources the trusted bridge.
set -euo pipefail
repo="${1:?project root}"; run="${2:?private runtime root}"; library="${3:?installed helper root}"
launcher="$repo/scripts/run_tw_day_trade_services.sh"
[[ -f "$launcher" && ! -L "$launcher" && -f "$repo/.env" && ! -L "$repo/.env" ]] || exit 2
[[ -d "$run" && ! -L "$run" && "$(stat -c '%u:%a' "$run")" == "$(id -u):700" ]] || exit 2
if [[ "$(sha256sum "$launcher" | cut -d' ' -f1)" == df1f72420b2fe2e06ac169c168b60bef781901b2f1c64a496bb3f9fde7b7f552 ]]; then
  target="$library/tw_day_trade_legacy_env_bridge.sh"
  [[ -f "$target" && ! -L "$target" && -f "$library/service_env_data.sh" ]] || exit 2
elif ! grep -Fq 'source "$SHIOAJI_ENV_FILE"' "$launcher" &&
     grep -Fxq '  stockagent_service_env "$SHIOAJI_ENV_FILE" quotes' "$launcher" &&
     grep -Fxq '  stockagent_service_env "$SHIOAJI_ENV_FILE" engine' "$launcher"; then
  target="$repo/.env"  # the modern launcher reads data, never shell
else
  echo 'Unknown TW engine environment loader; shared credentials were not executed' >&2
  exit 2
fi
view="$run/engine.env"
if [[ -L "$view" && "$(readlink "$view")" == "$target" ]]; then exit 0; fi
[[ ! -e "$view" || -L "$view" ]] || exit 2
ln -s -- "$target" "$run/.next-$$"
mv -Tf -- "$run/.next-$$" "$view"
