#!/usr/bin/env bash
# Local storage maintenance only; every payload uses its original source lock.
set -euo pipefail
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source "$repo_root/scripts/runtime_env.sh"
: "${STOCKAGENT_SOURCE_WORKING_COHORT:?fixed source census required}"
: "${STOCKAGENT_SOURCE_WORKING_PROGRESS:?progress path required}"
if ! ensure_enrolled_wsl_identity "$repo_root"; then
  exit 75
fi
exec_fintech_python scripts/migrate_source_working_storage.py --apply \
  --inventory "$STOCKAGENT_SOURCE_WORKING_COHORT" \
  --output "$STOCKAGENT_SOURCE_WORKING_PROGRESS" \
  --until-complete --seconds 5 --workers 4 --native-boundary-wait-seconds 60 \
  --capacity-wait-seconds 60 --max-runtime-seconds 300
