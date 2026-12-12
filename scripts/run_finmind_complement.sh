#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source "$repo_root/scripts/runtime_env.sh"
ensure_enrolled_wsl_identity "$repo_root" || exit 75

cycle_args=()
if [[ -n "${FINMIND_COMPLEMENT_MAX_REQUESTS_PER_CYCLE:-}" ]]; then
  cycle_args=(--max-requests "$FINMIND_COMPLEMENT_MAX_REQUESTS_PER_CYCLE")
fi

run_fintech_python -m downloader.download_finmind_complement \
  --root "$repo_root/data_finmind/complement" \
  "${cycle_args[@]}" \
  --loop
