#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/runtime_env.sh"
cd "$repo_root"
export PYTHONDONTWRITEBYTECODE=1
exec_fintech_python "$repo_root/scripts/run_tw_score_attribution.py" "$@"
