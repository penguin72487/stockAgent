#!/usr/bin/env bash
set -euo pipefail

# Type=simple reports active before Python has bound its loopback socket.
# Keep systemd's start job pending until the actual read-only gateway responds.
ready_seconds="${STOCKAGENT_PUBLIC_DASHBOARD_READY_TIMEOUT_SECONDS:-300}"
ready_port="${STOCKAGENT_PUBLIC_DASHBOARD_PORT:-8770}"
if [[ ! "$ready_seconds" =~ ^[1-9][0-9]*$ ]] || ((ready_seconds > 600)); then
    echo "invalid public-dashboard readiness timeout" >&2
    exit 2
fi
if [[ ! "$ready_port" =~ ^[1-9][0-9]*$ ]] || ((ready_port > 65535)); then
    echo "invalid public-dashboard readiness port" >&2
    exit 2
fi
deadline=$((SECONDS + ready_seconds))
while ((SECONDS < deadline)); do
    if /usr/bin/curl --silent --fail --output /dev/null --max-time 2 \
        "http://127.0.0.1:${ready_port}/healthz"; then
        exit 0
    fi
    sleep 1
done
echo "public-dashboard gateway readiness timed out after ${ready_seconds}s" >&2
exit 1
