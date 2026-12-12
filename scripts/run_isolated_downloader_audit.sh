#!/usr/bin/env bash
# Verify a fixed source generation while the live checkout and collectors continue.
set -euo pipefail
script="$(readlink -f "${BASH_SOURCE[0]}")"
repo="$(dirname "$(dirname "$script")")"
sources=(downloader scripts stockagent test services)

if [[ "${1:-}" != --inside-downloader-audit ]]; then
  scratch="$(mktemp -d /tmp/stockagent-downloader-audit.XXXXXXXX)"
  trap 'rm -rf -- "$scratch"' EXIT
  cd "$repo"
  # Runtime data, account files and the caller's environment stay in place.
  options=(--archive --exclude=__pycache__ --exclude=.pytest_cache --exclude=node_modules)
  stable=0
  for attempt in 1 2; do
    rsync "${options[@]}" --delete "${sources[@]}" "$scratch/"
    changes="$(rsync "${options[@]}" --checksum --dry-run --itemize-changes --delete "${sources[@]}" "$scratch/")"
    if [[ -z "$changes" ]]; then stable=1; break; fi
  done
  if (( ! stable )); then echo "Downloader sources changed during snapshot preparation" >&2; exit 75; fi
  unshare --mount --propagation private -- bash "$script" --inside-downloader-audit "$scratch" "$@"
  exit $?
fi

shift
scratch="$1"
shift
[[ "$scratch" == /tmp/stockagent-downloader-audit.* && -d "$scratch" && ! -L "$scratch" \
   && "$(stat -c '%u:%a' "$scratch")" == "$(id -u):700" \
   && "$(readlink /proc/self/ns/mnt)" != "$(readlink /proc/1/ns/mnt)" ]]
for directory in "${sources[@]}"; do
  mount --bind "$scratch/$directory" "$repo/$directory"
  mount -o remount,bind,ro "$repo/$directory"
done
cd "$repo"
source scripts/runtime_env.sh
export PYTHONDONTWRITEBYTECODE=1
run_fintech_python scripts/check_downloader_functions.py "$@"
