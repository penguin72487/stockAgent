#!/usr/bin/env bash
# Cold operations must observe the same mount namespace as their systemd owner.
set -euo pipefail
stockagent_operation_script="$(readlink -f "${BASH_SOURCE[0]}")"
stockagent_operation_root="$(dirname "$(dirname "$stockagent_operation_script")")"
case "${1:-}" in
  scripts/audit_node_storage_roles.py|scripts/data_cache.py|scripts/retire_local_offline_artifacts.py|scripts/prune_verified_return_scratch.py|scripts/return_remote_legacy_archives.py|scripts/benchmark_wsl_cold_blob_write.py|scripts/organize_vast_bulk_archives.py|scripts/receive_vast_bulk_archives.py|scripts/install_vast_bulk_return.py|scripts/enroll_vast_legacy_cache_capture.py|scripts/benchmark_remote_cold_transport.py|scripts/benchmark_cold_pack_read.py|scripts/benchmark_legacy_archive_workflow.py|scripts/benchmark_cold_blob_read.py|scripts/handoff_remote_legacy_archive_worker.py|scripts/discard_cold_testing_artifacts.py) ;;
  scripts/discard_local_testing_artifacts.py|scripts/wsl_maintenance_resume.py|scripts/stage_d_cold_relocation.py|scripts/attribute_staged_cold_objects.py|scripts/audit_v3_retirement_scope.py|scripts/build_edge_reader_recovery_bundle.py|scripts/run_edge_reader_recovery.py|scripts/run_source_local_repack_queue.py|scripts/run_prepared_stream_install_queue.py|scripts/run_dedup_candidate_queue.py|scripts/run_v3_reader_activation_queue.py|scripts/run_vast_sealed_e_handoff.py|scripts/run_source_local_retirement_queue.py|scripts/run_foreign_head_handoff_queue.py|scripts/prepare_handoff_source_repack.py|scripts/run_handoff_source_repack_queue.py|scripts/run_handoff_private_d_queue.py|scripts/retire_handoff_private_d.py|scripts/run_handoff_private_retirement_queue.py|scripts/prepare_handoff_index_archive.py|scripts/run_handoff_index_archive_queue.py|scripts/run_handoff_index_prepack_queue.py|scripts/run_handoff_index_coverage_queue.py|scripts/publish_handoff_index_archive.py|scripts/run_handoff_index_d_queue.py|scripts/plan_handoff_index_integration.py|scripts/run_handoff_index_integration_queue.py) ;;
  scripts/run_private_subset_reuse_queue.py|scripts/run_offline_replay_pair_migration.py|scripts/reload_offline_migration_at_checkpoint.py|scripts/recover_fred_exact_pin.py|scripts/run_packed_object_placement.py) ;;
  scripts/run_drive_migration_spool.py|scripts/run_personal_drive_offload.py) ;;
  *) printf '%s\n' 'Use an explicitly supported authority storage operation.' >&2; exit 64 ;;
esac
if [[ "$(readlink /proc/self/ns/mnt)" != "$(readlink /proc/1/ns/mnt)" ]]; then
  exec nsenter -t 1 -m -- /bin/bash "$stockagent_operation_script" "$@"
fi
cd "$stockagent_operation_root"
stockagent_owner_environment=/etc/stockagent/remote-cold-artifact-ingress.env
if [[ -f "$stockagent_owner_environment" && ! -L "$stockagent_owner_environment" ]]; then
  [[ "$(stat -c '%a:%u' "$stockagent_owner_environment")" == 600:0 ]] || exit 78
  set -a
  source "$stockagent_owner_environment"
  set +a
fi
source scripts/runtime_env.sh
if [[ -S /run/WSL/1_interop && ! -S "${WSL_INTEROP:-/missing}" ]]; then
  export WSL_INTEROP=/run/WSL/1_interop
fi
# The read-only minute observer must start even when a Windows executable
# lookup is stuck in 9p. Its native probes are already single-flight workers
# using absolute executable paths. Keep Python as systemd's actual owner.
if [[ "${1:-}" == scripts/audit_node_storage_roles.py && "${2:-}" == --monitor ]]; then
  exec_fintech_python "$@"
fi
if ! command -v powershell.exe >/dev/null 2>&1 && [[ -f /mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe ]]; then
  export PATH="$PATH:/mnt/c/Windows/System32/WindowsPowerShell/v1.0"
fi
# A long child must not return to a live file that another rollout may edit.
# Keep runtime selection canonical and replace this shell with a fixed body.
exec /bin/bash -c 'source scripts/runtime_env.sh; run_fintech_python "$@"' stockagent-authority-python "$@"
