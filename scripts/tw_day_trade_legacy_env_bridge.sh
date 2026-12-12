# Sourced only by the pinned, legacy paper-engine child. The web process never
# receives these variables. This file and the runtime symlink contain no keys.
source /usr/local/lib/stockagent-daytrade-env/service_env_data.sh
stockagent_service_env "${REPO_ROOT:?}/.env" quotes
stockagent_service_env "$REPO_ROOT/.env" engine
