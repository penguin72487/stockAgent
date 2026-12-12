#!/usr/bin/env bash
# SDK imports can refresh their default cache. Isolate those paths during tests.
set -euo pipefail
stockagent_test_script="$(readlink -f "${BASH_SOURCE[0]}")"
stockagent_test_repo="$(dirname "$(dirname "$stockagent_test_script")")"

if [[ "${1:-}" != --inside-sdk-test-namespace ]]; then
  stockagent_test_scratch="$(mktemp -d /tmp/stockagent-sdk-tests.XXXXXXXX)"
  trap 'rm -rf -- "$stockagent_test_scratch"' EXIT
  mkdir -m 700 "$stockagent_test_scratch/finlab" "$stockagent_test_scratch/shioaji"
  unshare --mount --propagation private -- /bin/bash "$stockagent_test_script" \
    --inside-sdk-test-namespace "$stockagent_test_scratch" "$@"
  exit $?
fi

shift
stockagent_test_scratch="$1"
shift
[[ "$stockagent_test_scratch" == /tmp/stockagent-sdk-tests.* \
  && -d "$stockagent_test_scratch" && ! -L "$stockagent_test_scratch" \
  && "$(stat -c '%u' "$stockagent_test_scratch")" == "$(id -u)" \
  && "$(readlink /proc/self/ns/mnt)" != "$(readlink /proc/1/ns/mnt)" ]]
mount --bind "$stockagent_test_scratch/finlab" /root/finlab_db
mount --bind "$stockagent_test_scratch/shioaji" /root/.shioaji/data
cd "$stockagent_test_repo"
source scripts/runtime_env.sh
run_fintech_python -m pytest "$@"
