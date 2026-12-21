#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
ulimit -c 0
umask 077
# The policy-only entry requires no ambient env, home, SDK or .env.
# Pin imports to this checkout without importing site or sitecustomize.
exec /usr/bin/env -i PATH=/usr/bin:/bin /usr/bin/python3 -IBS -c '
import sys
sys.path.insert(0, sys.argv.pop(1))
from downloader.shioaji_us_history_access import main
raise SystemExit(main())
' "$repo_root" "$@"
