#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source scripts/runtime_env.sh
ensure_enrolled_wsl_identity "$repo_root"
ulimit -c 0
# A Taiwan writer may release the shared history login between hourly wakes.
# Wait outside the Python process and release the slot while waiting.
budget_seconds="$(run_fintech_python - <<'PY'
from datetime import datetime,UTC
from downloader.download_shioaji_us_history import next_wakes
now = datetime.now(UTC)
print(max(1, int((next_wakes(now)[0] - now).total_seconds()) - 20))
PY
)"
stop=$((SECONDS + budget_seconds))
while (( SECONDS < stop )); do
  SHIOAJI_US_ACTIVE_FOP_WORKERS="$(pgrep -fc '[p]ython .*downloader\.stream_shioaji_taifex_bidask' || true)"
  export SHIOAJI_US_ACTIVE_FOP_WORKERS
  rc=0
  run_fintech_python -m downloader.download_shioaji_us_history --max-seconds "$((stop-SECONDS+1))" "$@" || rc=$?
  if (( rc > 128 && rc <= 192 )); then
    run_fintech_python -m downloader.download_shioaji_us_history "$@" --native-exit "$rc"
  fi
  if (( rc != 79 )); then exit "$rc"; fi
  remaining=$((stop - SECONDS))
  if (( remaining > 0 )); then sleep "$((remaining < 60 ? remaining : 60))"; fi
done
