#!/usr/bin/env bash
set -euo pipefail

# A symlink installation still discovers the checkout that owns this script.
agent_script="$(readlink -f -- "${BASH_SOURCE[0]}")"
agent_cwd_root="$(git rev-parse --show-toplevel 2>/dev/null || true)"
if [[ -n "$agent_cwd_root" && -f "$agent_cwd_root/scripts/runtime_env.sh" ]]; then
  agent_default_repo="$agent_cwd_root"
else
  agent_default_repo="$(cd -- "$(dirname -- "$agent_script")/.." && pwd -P)"
fi
agent_repo="${STOCKAGENT_REPO_ROOT:-$agent_default_repo}"
if [[ ! -f "$agent_repo/scripts/agent_workflow.py" ]]; then
  printf 'Agent workflow not found in %s\n' "$agent_repo" >&2
  exit 1
fi
export STOCKAGENT_REPO_ROOT="$agent_repo"
if [[ "${1:-}" == "work" ]]; then
  shift
  exec /bin/bash "$agent_repo/scripts/stockagent-control.sh" "$@"
fi
# Read-only task progress has no dispatcher. Preserve the queued runner's code identity.
if [[ "${1:-}" == task && "${2:-}" == progress ]]; then
  source "$agent_repo/scripts/runtime_env.sh" --stockagent-defer-brief-activation "$agent_repo/scripts/runtime_env.sh"
  shift 2
  run_fintech_python "$agent_repo/scripts/agent_task_progress.py" "$@"
  exit 0
fi
if [[ "${1:-}" == status && "${2:-}" == --brief ]]; then
  # Never use this path for execution, full status, or index maintenance.
  source "$agent_repo/scripts/runtime_env.sh" --stockagent-defer-brief-activation "$agent_repo/scripts/runtime_env.sh"
else
  source "$agent_repo/scripts/runtime_env.sh"
fi
run_fintech_python "$agent_repo/scripts/agent_workflow.py" "$@"
