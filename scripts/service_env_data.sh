#!/usr/bin/env bash
# Data-only parser for local service launchers. Never source a
# shared credentials file: it is not a shell script. Do not print values.
stockagent_service_env() {
  local file="$1" role="$2" line key value
  [[ -r "$file" ]] || return 1
  case "$role" in quotes|discord|control|engine|shioaji) ;; *) return 2 ;; esac
  local assignment='^[[:space:]]*(export[[:space:]]+)?([A-Za-z_][A-Za-z0-9_]*)[[:space:]]*=(.*)$'
  local single="^'([^']*)'[[:space:]]*(#.*)?$" double='^"([^"]*)"[[:space:]]*(#.*)?$'
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" =~ $assignment ]] || continue
    key="${BASH_REMATCH[2]}"; value="${BASH_REMATCH[3]}"
    case "$role:$key" in
      shioaji:SHIOAJI_*|quotes:SHIOAJI_*|quotes:FINMIND_*|quotes:FUGLE_*|quotes:FINLAB_*|quotes:FUBON_*|quotes:STOCKAGENT_CONTACT_EMAIL) ;;
      discord:DISCORD_*|discord:STOCKAGENT_*|control:STOCKAGENT_*) ;;
      engine:STOCKAGENT_*|engine:TW_DAY_TRADE_*) ;;
      *) continue ;;
    esac
    value="${value#"${value%%[![:space:]]*}"}"; value="${value%"${value##*[![:space:]]}"}"
    if [[ "$value" =~ $single || "$value" =~ $double ]]; then
      value="${BASH_REMATCH[1]}"
    elif [[ "${value:0:1}" == '"' || "${value:0:1}" == "'" ]]; then
      printf 'Invalid quoted setting: %s\n' "$key" >&2
      return 2
    else
      value="${value%%[[:space:]]\#*}"
      value="${value%"${value##*[![:space:]]}"}"
    fi
    export "$key=$value"
  done < "$file"
  return 0
}

# A one-shot systemd request can warm a specific immutable Gateway without
# replacing the shared credentials inode pinned by the trading engine. The
# bot still enforces its original 15-minute, offhours and no-opening guard.
stockagent_discord_runtime_env() {
  local file="$1" pin="${STOCKAGENT_SERVICE_CODE_RELEASE:-}"
  local requested_pin="${STOCKAGENT_SCOPED_WARMUP_RELEASE:-}" expiry="${STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL:-}"
  local clock='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([+-][0-9]{2}:[0-9]{2}|Z)$'
  stockagent_service_env "$file" discord || return
  if [[ "$pin" == /*/release.json && "$requested_pin" == "$pin" &&
        "$pin" == "${STOCKAGENT_SERVICE_CODE_RELEASE:-}" && "$expiry" =~ $clock ]]; then
    export STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL="$expiry"
  fi
  return 0
}
