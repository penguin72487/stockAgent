#!/usr/bin/env python3
"""Retire only explicitly allowlisted, already-enrolled complete hot runs."""

from __future__ import annotations

import argparse
from dataclasses import replace
import json
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.manage_cold_artifacts import _bridge_inactive  # noqa: E402
from scripts.manage_packed_retention import _syncthing, _wait_for_convergence  # noqa: E402
from stockagent.data_sync.artifact_retirement import (  # noqa: E402
    apply_artifact_retirement,
    load_retirement_peer_names,
    plan_artifact_retirement,
)
from stockagent.data_sync.cold_artifacts import load_cold_artifact_registry  # noqa: E402
from stockagent.data_sync.desync_snapshots import (  # noqa: E402
    SnapshotError,
    _utc_iso_from_ns,
    atomic_write_json,
)
from stockagent.data_sync.legacy_artifact_archive import (  # noqa: E402
    apply_archive_stage_prune, load_legacy_specs, plan_archive_stage_prune,
    recover_archive_stage_quarantine, reviewed_retired_stage,
)
from stockagent.data_sync.legacy_artifact_retirement import (  # noqa: E402
    apply_legacy_retirement,
    plan_legacy_retirement,
)
from stockagent.data_sync.packed_retention import RetentionConfig  # noqa: E402


def scheduled_specs(policy_path: Path, registry_path: Path, authority: str):
    policy = json.loads(policy_path.read_text(encoding="utf-8"))
    if policy.get("schema_version") != 1 or policy.get("authority_node_id") != authority:
        raise SnapshotError("scheduled artifact policy authority/schema mismatch")
    names = policy.get("scheduled_datasets")
    if not isinstance(names, list) or not names or any(
        not isinstance(name, str) or not name for name in names
    ) or len(names) != len(set(names)):
        raise SnapshotError("scheduled artifact dataset allowlist is invalid")
    registry = load_cold_artifact_registry(registry_path)
    specs = []
    for name in names:
        spec = registry.get(name)
        if spec is None or spec.maximum_file_bytes is not None:
            raise SnapshotError(f"scheduled artifact is not a registered full run: {name}")
        if not spec.relative_root.startswith("markets/"):
            raise SnapshotError(f"scheduled artifact is outside markets: {name}")
        specs.append(spec)
    return specs


def scheduled_legacy_specs(policy_path: Path, catalog_path: Path, authority: str):
    policy = json.loads(policy_path.read_text(encoding="utf-8"))
    if policy.get("schema_version") != 1 or policy.get("authority_node_id") != authority:
        raise SnapshotError("scheduled legacy policy authority/schema mismatch")
    names = policy.get("scheduled_legacy_datasets", [])
    if not isinstance(names, list) or any(
        not isinstance(name, str) or not name for name in names
    ) or len(names) != len(set(names)):
        raise SnapshotError("scheduled legacy dataset allowlist is invalid")
    catalog = load_legacy_specs(catalog_path)
    specs = []
    for name in names:
        spec = catalog.get(name)
        if spec is None:
            raise SnapshotError(f"scheduled legacy dataset is not allowlisted: {name}")
        specs.append(spec)
    return specs


def _active_lease_deferred_row(
    dataset: str, state: dict, *, now_ns: int
) -> dict[str, object] | None:
    """Do not hash C/D payloads when a verified hot-use lease forbids retirement.

    This is only a cheap negative gate. An expired or invalid lease still takes
    the full source, mirror, backup, process-reference, and peer verification
    path before any plan can become apply-ready.
    """

    if state.get("schema_version") != 1 or state.get("state") != "hot-enrolled":
        return None
    try:
        last_used_ns = int(state["last_used_ns"])
    except (KeyError, TypeError, ValueError):
        return None
    if last_used_ns <= 0 or last_used_ns > now_ns + 5_000_000_000:
        return None
    expires_ns = last_used_ns + 7 * 86_400_000_000_000
    if now_ns >= expires_ns:
        return None
    return {
        "dataset": dataset,
        "action": "deferred",
        "blockers": ["seven-day-use-lease-active"],
        "lease_expires_at": _utc_iso_from_ns(expires_ns),
        "snapshot_id": None,
        "verification": "not_checked_active_lease",
    }


def prune_retired_stages(specs, sync_root, *, artifact_root, state_root, apply):
    """Continue only individually pinned, already retired encoding workspaces.

    These ignored workspaces are not transport. Their original complete cold
    recovery, retirement/process/pin and quarantine gates own every unlink.
    A busy transport observer must not strand these disposable encodings.
    """
    from stockagent.data_sync.packed_snapshots import PackedPublicationBusy, _try_publication_lock

    rows = []
    for spec in specs:
        binding = reviewed_retired_stage(spec)
        if binding is None:
            continue
        target = state_root / 'stage-pruning' / spec.dataset
        target.mkdir(parents=True, exist_ok=True)
        try:
            with _try_publication_lock(target / 'stage-prune-owner.lock'):
                result = _prune_retired_stage(spec, binding, target, sync_root,
                    artifact_root=artifact_root, state_root=state_root, apply=apply)
        except PackedPublicationBusy:
            result = {'dataset': spec.dataset, 'action': 'deferred',
                      'blockers': ['stage-prune-owner-busy'], 'deleted': False}
        rows.append(result)
    return rows


def _prune_retired_stage(spec, binding, target, sync_root, *, artifact_root, state_root, apply):
    from scripts.retire_local_offline_artifacts import stage_prune_progress
    from stockagent.data_sync.desync_snapshots import sha256_file

    stage = spec.stage_root / spec.dataset
    retired_path = state_root / 'retirements' / (spec.dataset + '.json')
    retry_path = target / 'retry.json'
    retry = json.loads(retry_path.read_text()) if retry_path.exists() else {}
    if retry.get('binding') != binding:
        retry = {'binding': binding, 'attempts': 0}
    blocked_by_retry = ('stage-prune-retry-limit' if retry.get('attempts', 0) >= 3 else
                        'stage-prune-retry-wait' if retry.get('next_retry_epoch', 0) > time.time() else None)
    deferred = {'dataset': spec.dataset, 'action': 'deferred', 'blockers': [blocked_by_retry],
                'next_retry_epoch': retry.get('next_retry_epoch')}
    try:
        if retired_path.is_symlink() or sha256_file(retired_path) != binding['retirement_receipt_sha256']:
            raise SnapshotError('fixed encoding-stage retirement receipt differs')
        original = json.loads(retired_path.read_text())
        if (original.get('state') != 'cold-only' or original.get('dataset') != spec.dataset
                or original.get('relative_root') != spec.relative_root
                or original.get('snapshot_id') != binding.get('retired_parent_snapshot_id', binding['snapshot_id'])):
            raise SnapshotError('fixed encoding-stage retirement identity differs')
        result_path = target / 'stage-pruned.json'
        if not stage.exists() and not stage.is_symlink() and result_path.exists():
            result = json.loads(result_path.read_text())
            if (result.get('pruned') is not True or result.get('dataset') != spec.dataset
                    or result.get('snapshot_id') != binding['snapshot_id']
                    or result.get('manifest_sha256') != binding['manifest_sha256']
                    or (artifact_root / spec.relative_root).exists()
                    or (artifact_root / spec.relative_root).is_symlink()):
                raise SnapshotError('completed encoding-stage receipt or source differs')
            if retry.get('attempts'):
                atomic_write_json(retry_path, {'binding': binding, 'attempts': 0,
                    'completed_receipt_sha256': sha256_file(result_path)})
            return {'dataset': spec.dataset, 'action': 'already-pruned', 'deleted': False}
        if blocked_by_retry:
            return deferred
        # Persist the fixed enrollment separately from progress, never
        # renew an old verification's time on a timer observation.
        atomic_write_json(target / 'binding.json', {'dataset': spec.dataset, **binding})
        with stage_prune_progress(spec, target, binding) as report:
            plan_path = target / 'stage-prune-plan.json'
            if not stage.exists() and not stage.is_symlink() and plan_path.exists():
                if not apply:
                    raise SnapshotError('interrupted stage quarantine requires original owner recovery')
                recover_archive_stage_quarantine(spec, sync_root, artifact_root=artifact_root,
                    state_root=state_root, owned_failed_plan=json.loads(plan_path.read_text()),
                    journal=target / ('quarantine-recovery-' + str(time.time_ns()) + '.json'))
            plan = plan_archive_stage_prune(spec, sync_root, artifact_root=artifact_root,
                                            state_root=state_root, progress=report)
            atomic_write_json(plan_path, plan)
            row = {'dataset': spec.dataset, 'action': 'stage-prune-eligible', 'deleted': False,
                   'reclaimable_allocated_file_bytes': plan['reclaimable_allocated_file_bytes']}
            if apply:
                result = apply_archive_stage_prune(spec, sync_root, artifact_root=artifact_root,
                    state_root=state_root, expected_fingerprint=plan['stage_fingerprint'],
                    owned_verified_plan=plan, progress=report)
                atomic_write_json(result_path, result)
                row.update(action='encoding-stage-pruned', deleted=True,
                    reclaimed_allocated_file_bytes=result['reclaimed_allocated_file_bytes'])
            atomic_write_json(target / 'result.json', {**row, 'checked_at_epoch': time.time(),
                'snapshot_id': binding['snapshot_id'], 'manifest_sha256': binding['manifest_sha256'],
                'prune_receipt_sha256': sha256_file(result_path) if apply else None,
                'cold_objects_deleted': 0, 'nas_snapshots_deleted': 0})
        atomic_write_json(retry_path, {'binding': binding, 'attempts': 0})
        return row
    except (OSError, ValueError, SnapshotError) as error:
        if blocked_by_retry:
            return deferred
        from stockagent.data_sync.windows_cold_io import _NO_INTEROP_MESSAGE, retryable_interop_startup
        message = str(error)
        transport_wait = (message == _NO_INTEROP_MESSAGE or retryable_interop_startup(message.encode())
                          or message in {'Native batch failed (startup-eof, output_bytes=0); no metadata sent',
                                         'Native batch failed (startup-timeout, output_bytes=0); no metadata sent'})
        if transport_wait or message == 'encoding stage has live process references':
            # A busy reader or an unavailable Windows transport supplies no
            # verdict about the recovery proof. Preserve the proof retry budget.
            now = time.time()
            reason = 'stage-prune-native-unavailable' if transport_wait else 'stage-prune-reader-busy'
            retry.update(availability_waits=retry.get('availability_waits', 0)+1,
                         next_retry_epoch=now+60, checked_at_epoch=now, error=message)
            atomic_write_json(retry_path, retry)
            return {'dataset': spec.dataset, 'action': 'deferred', 'blockers': [reason], 'deleted': False,
                    'next_retry_epoch': retry['next_retry_epoch']}
        retry.update(attempts=retry.get('attempts', 0) + 1, next_retry_epoch=time.time() + 300,
                     error_type=type(error).__name__, error=str(error), checked_at_epoch=time.time())
        atomic_write_json(retry_path, retry)
        atomic_write_json(target / ('failure-' + str(time.time_ns()) + '.json'), retry)
        return {'dataset': spec.dataset, 'action': 'deferred',
                'blockers': ['encoding-stage-proof-failed'], 'deleted': False,
                'error': str(error), 'attempts': retry['attempts']}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument('--prune-retired-stages', action='store_true',
                        help='also verify/prune the separately pinned retired D encoding workspaces')
    parser.add_argument(
        "--manual-immediate", action="store_true",
        help="explicit one-shot lease-age bypass; automatic timers never use this flag",
    )
    parser.add_argument("--dataset", action="append", help="select one enrolled allowlisted dataset; repeatable")
    parser.add_argument("--receipt-dir", type=Path, help="persist each plan/result before advancing to the next dataset")
    parser.add_argument(
        "--registry", type=Path, default=REPO_ROOT / "configs/data_sync/cold_artifacts.json"
    )
    parser.add_argument(
        "--policy", type=Path, default=REPO_ROOT / "configs/data_sync/artifact_retirement.json"
    )
    parser.add_argument(
        "--retention-config",
        type=Path,
        default=REPO_ROOT / "configs/data_sync/packed_retention.json",
    )
    parser.add_argument("--state-root", type=Path, default=Path("/var/lib/stockagent-cold-artifacts"))
    parser.add_argument(
        "--legacy-catalog",
        type=Path,
        default=REPO_ROOT / "configs/data_sync/legacy_artifact_archives.json",
    )
    parser.add_argument(
        "--legacy-state-root", type=Path, default=Path("/var/lib/stockagent-legacy-artifacts")
    )
    parser.add_argument("--artifact-root", type=Path, default=REPO_ROOT / "artifacts")
    parser.add_argument("--hot-root", type=Path, default=Path("/srv/stockagent-artifacts-hot"))
    args = parser.parse_args()
    try:
        cfg = RetentionConfig.load(args.retention_config, repo_root=REPO_ROOT)
        if cfg.authority_node_id != "penguin":
            raise SnapshotError("automatic hot retirement is penguin-only")
        specs = scheduled_specs(args.policy, args.registry, cfg.authority_node_id)
        legacy_specs = scheduled_legacy_specs(
            args.policy, args.legacy_catalog, cfg.authority_node_id
        )
        if args.dataset:
            allowed = {spec.dataset for spec in [*specs, *legacy_specs]}
            if len(set(args.dataset)) != len(args.dataset) or set(args.dataset) - allowed:
                raise SnapshotError("selected datasets must be unique members of the retirement allowlist")
            order = {name: index for index, name in enumerate(args.dataset)}
            specs = sorted((spec for spec in specs if spec.dataset in order), key=lambda spec: order[spec.dataset])
            legacy_specs = sorted((spec for spec in legacy_specs if spec.dataset in order), key=lambda spec: order[spec.dataset])
        required_peers = load_retirement_peer_names(
            args.policy, authority_node_id=cfg.authority_node_id
        )
        cfg = replace(cfg, required_peer_names=required_peers)
        # A periodic D: rescan is not a reason to relax convergence, but a
        # manual run can wait briefly for it instead of repeatedly hashing
        # large sources or stranding verified bytes in quarantine mid-scan.
        # Automatic runs retain the immediate, fail-closed observation.
        def transport_probe():
            return _wait_for_convergence(cfg, 300) if args.manual_immediate else _syncthing(cfg)

        rows = []
        def record(dataset: str, phase: str, value: dict) -> None:
            if args.receipt_dir is not None:
                atomic_write_json(args.receipt_dir / f"{dataset}.{phase}.json", value)
                atomic_write_json(args.receipt_dir / "progress.json", {
                    "apply": args.apply, "manual_immediate": args.manual_immediate,
                    "current_dataset": dataset, "phase": phase, "rows": rows,
                    "checked_at": _utc_iso_from_ns(time.time_ns()),
                })
        if args.prune_retired_stages:
            rows.extend(prune_retired_stages(legacy_specs, cfg.sync_root,
                artifact_root=args.artifact_root, state_root=args.legacy_state_root, apply=args.apply))
        peer_proof = transport_probe()
        if peer_proof.get("ok") is not True:
            print(json.dumps({"state": "deferred", "reason": "cold-peer-not-converged", "peer": peer_proof,
                              "rows": rows}))
            return 0
        for spec in specs:
            state_path = args.state_root / "retirements" / f"{spec.dataset}.json"
            if not state_path.is_file():
                rows.append({"dataset": spec.dataset, "action": "skip-not-enrolled"})
                continue
            state = json.loads(state_path.read_text(encoding="utf-8"))
            if (
                state.get("dataset") != spec.dataset
                or state.get("artifact_relative_root") != spec.relative_root
            ):
                raise SnapshotError(f"retirement state identity mismatch: {state_path}")
            if state.get("state") != "hot-enrolled":
                rows.append({"dataset": spec.dataset, "action": "skip-state", "state": state.get("state")})
                continue
            lease_row = _active_lease_deferred_row(
                spec.dataset, state, now_ns=time.time_ns()
            ) if not args.manual_immediate else None
            if lease_row is not None:
                rows.append(lease_row)
                continue
            options = {
                "artifact_root": args.artifact_root,
                "hot_root": args.hot_root,
                "sync_root": cfg.sync_root,
                "materialized_root": cfg.materialized_root,
                "state_root": args.state_root,
                "backup_config": cfg.backup_config,
                "peer_proof": peer_proof,
                "peer_probe": transport_probe,
                "required_peer_names": required_peers,
                "bridge_inactive": _bridge_inactive(args.hot_root),
                "manual_immediate": args.manual_immediate,
            }
            record(spec.dataset, "planning", {"dataset": spec.dataset, "deleted": False})
            try:
                plan = plan_artifact_retirement(spec, **options)
            except (OSError, ValueError, SnapshotError) as exc:
                rows.append({"dataset": spec.dataset, "action": "deferred",
                             "blockers": ["cold-or-hot-proof-failed"],
                             "verification": "failed_read_only", "error": str(exc),
                             "deleted": False})
                record(spec.dataset, "blocked", rows[-1])
                continue
            record(spec.dataset, "plan", plan)
            row = {
                "dataset": spec.dataset,
                "action": "eligible" if plan["apply_ready"] else "deferred",
                "blockers": plan["blockers"],
                "lease_expires_at": plan["lease_expires_at"],
                "snapshot_id": plan["snapshot_id"],
            }
            # A live reference must renew its lease even when retirement is
            # blocked; otherwise a short gap between daily scans could retire
            # a recently used run immediately after its original expiry.
            if args.apply and (
                plan["apply_ready"] or (not args.manual_immediate and "artifact-has-process-references" in plan["blockers"])
            ):
                record(spec.dataset, "applying", {"dataset": spec.dataset, "plan_fingerprint": plan["plan_fingerprint"]})
                result = apply_artifact_retirement(
                    spec, expected_fingerprint=plan["plan_fingerprint"], **options
                )
                row["action"] = result["action"]
                row["deleted"] = result["deleted"]
                row["reclaimed_allocated_file_bytes"] = result.get("reclaimed_allocated_file_bytes", 0)
                record(spec.dataset, "result", result)
            rows.append(row)
            record(spec.dataset, "completed", row)
        for spec in legacy_specs:
            state_path = args.legacy_state_root / "retirements" / f"{spec.dataset}.json"
            if not state_path.is_file():
                rows.append({"dataset": spec.dataset, "action": "skip-not-enrolled"})
                continue
            state = json.loads(state_path.read_text(encoding="utf-8"))
            if (
                state.get("dataset") != spec.dataset
                or state.get("relative_root") != spec.relative_root
            ):
                raise SnapshotError(f"legacy retirement state identity mismatch: {state_path}")
            if state.get("state") != "hot-enrolled":
                rows.append({"dataset": spec.dataset, "action": "skip-state", "state": state.get("state")})
                continue
            lease_row = _active_lease_deferred_row(
                spec.dataset, state, now_ns=time.time_ns()
            ) if not args.manual_immediate else None
            if lease_row is not None:
                rows.append(lease_row)
                continue
            options = {
                "repo_root": REPO_ROOT,
                "artifact_root": args.artifact_root,
                "hot_root": args.hot_root,
                "sync_root": cfg.sync_root,
                "state_root": args.legacy_state_root,
                "materialized_root": cfg.materialized_root,
                "activation_root": args.state_root / "activations",
                "backup_config": cfg.backup_config,
                "peer_proof": peer_proof,
                "peer_probe": transport_probe,
                "bridge_inactive": _bridge_inactive(args.hot_root),
                "manual_immediate": args.manual_immediate,
            }
            record(spec.dataset, "planning", {"dataset": spec.dataset, "deleted": False})
            try:
                plan = plan_legacy_retirement(spec, **options)
            except (OSError, ValueError, SnapshotError) as exc:
                rows.append({"dataset": spec.dataset, "action": "deferred",
                             "blockers": ["cold-or-hot-proof-failed"],
                             "verification": "failed_read_only", "error": str(exc),
                             "deleted": False})
                record(spec.dataset, "blocked", rows[-1])
                continue
            record(spec.dataset, "plan", plan)
            row = {
                "dataset": spec.dataset,
                "action": "eligible" if plan["apply_ready"] else "deferred",
                "blockers": plan["blockers"],
                "lease_expires_at": plan["lease_expires_at"],
                "snapshot_id": plan["snapshot_id"],
            }
            if args.apply and (
                plan["apply_ready"] or (not args.manual_immediate and "artifact-has-process-references" in plan["blockers"])
            ):
                record(spec.dataset, "applying", {"dataset": spec.dataset, "plan_fingerprint": plan["plan_fingerprint"]})
                result = apply_legacy_retirement(
                    spec, expected_fingerprint=plan["plan_fingerprint"], **options
                )
                row["action"] = result["action"]
                row["deleted"] = result["deleted"]
                row["reclaimed_allocated_file_bytes"] = result.get("reclaimed_allocated_file_bytes", 0)
                record(spec.dataset, "result", result)
            rows.append(row)
            record(spec.dataset, "completed", row)
        summary = {"state": "partial_deferred" if any(row.get("action") == "deferred" for row in rows) else "ok",
                   "apply": args.apply, "manual_immediate": args.manual_immediate, "rows": rows,
                   "reclaimed_allocated_file_bytes": sum(row.get("reclaimed_allocated_file_bytes", 0) for row in rows)}
        if args.receipt_dir is not None:
            atomic_write_json(args.receipt_dir / "summary.json", summary)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    except (OSError, ValueError, SnapshotError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
