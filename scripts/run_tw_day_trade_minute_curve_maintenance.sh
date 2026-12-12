#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
source scripts/runtime_env.sh

# Receipt inspection and valuation from local downloader outputs require no
# credentials. The explicit missing-data subprocess owns credential loading.
# Never source the global downloader environment as a shell program here.

python_bin="$(resolve_fintech_python)"
exec "$python_bin" scripts/maintain_tw_day_trade_minute_curves.py "$@"
