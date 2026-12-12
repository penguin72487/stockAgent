#!/usr/bin/env python3
from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.data_sync.desync_snapshots import (  # noqa: E402
    DEFAULT_MAX_CLOCK_SKEW_SECONDS,
    SnapshotError,
    atomic_write_json,
)
from stockagent.data_sync.packed_snapshots import (  # noqa: E402
    DEFAULT_COMPRESSION_LEVEL,
    DEFAULT_LOOSE_FILE_THRESHOLD_BYTES,
    DEFAULT_PACK_BUCKETS,
    audit_packed_store,
    fetch_packed_snapshot,
    fetch_packed_subtree,
    initialize_packed_layout,
    publish_packed_snapshot,
    referenced_packed_objects,
    resolve_latest_packed,
    resolve_packed_pin,
    resolve_packed_snapshot_id,
    use_packed_subtree,
    verify_packed_snapshot,
    write_packed_pin,
)


def _sync_root(value: str | None) -> Path:
    selected = value or os.environ.get("STOCKAGENT_PACKED_SYNC_ROOT")
    if not selected:
        raise SnapshotError("provide --sync-root or STOCKAGENT_PACKED_SYNC_ROOT")
    return Path(selected).expanduser()


def _materialized_root(value: str | None, cold: Path | None = None) -> Path:
    selected = value or os.environ.get("STOCKAGENT_MATERIALIZED_ROOT")
    if not selected and cold is not None:
        from stockagent.data_sync.workspace_volume import demand_archive_root
        demand = demand_archive_root(cold, create=True)
        if demand is not None:
            return demand
    if not selected:
        raise SnapshotError(
            "provide --materialized-root or STOCKAGENT_MATERIALIZED_ROOT"
        )
    return Path(selected).expanduser()


def _metadata(values: list[str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for value in values:
        key, separator, item = value.partition("=")
        if not separator or not key.strip():
            raise SnapshotError(f"metadata must use KEY=VALUE: {value!r}")
        result[key.strip()] = item
    return result


def _resolved(args: argparse.Namespace, *, require_objects=True):
    root = _sync_root(args.sync_root)
    options = {} if require_objects else {'require_objects':False}
    if getattr(args, "from_pin", None):
        return resolve_packed_pin(root, args.from_pin, expected_dataset=args.dataset, **options)
    if getattr(args, "snapshot_id", None):
        return resolve_packed_snapshot_id(root, args.dataset, args.snapshot_id, **options)
    return resolve_latest_packed(
        root,
        args.dataset,
        max_clock_skew_seconds=args.max_clock_skew_seconds,
        **options,
    )


def _print(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def _process_read_counters() -> dict[str, int] | None:
    """Observe this process only; not host, Syncthing, or peer traffic."""

    try:
        lines = Path("/proc/self/io").read_text(encoding="ascii").splitlines()
    except OSError:
        return None
    values = dict(line.split(": ", 1) for line in lines if ": " in line)
    try:
        return {name: int(values[name]) for name in ("rchar", "read_bytes")}
    except (KeyError, ValueError):
        return None


def _add_resolution_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("dataset")
    release = parser.add_mutually_exclusive_group()
    release.add_argument("--snapshot-id")
    release.add_argument("--from-pin", type=Path, help="read the exact dataset and manifest recorded by a research run")
    parser.add_argument("--sync-root")
    parser.add_argument(
        "--max-clock-skew-seconds",
        type=int,
        default=DEFAULT_MAX_CLOCK_SKEW_SECONDS,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Publish small files as stable path-hash ZIP packs and large files as "
            "content-addressed blobs for Syncthing"
        )
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    init = subparsers.add_parser("init", help="initialize a packed sync root")
    init.add_argument("--sync-root")
    init.add_argument("--node-id")
    init.add_argument("--replace-ignore", action="store_true")
    init.add_argument("--replace-node-id", action="store_true")

    publish = subparsers.add_parser(
        "publish", help="publish an immutable packed snapshot"
    )
    publish.add_argument("dataset")
    publish.add_argument("source", type=Path)
    publish.add_argument("--sync-root")
    publish.add_argument("--node-id")
    publish.add_argument(
        "--loose-threshold-mib",
        type=int,
        default=DEFAULT_LOOSE_FILE_THRESHOLD_BYTES // (1024 * 1024),
    )
    publish.add_argument("--pack-buckets", type=int, default=DEFAULT_PACK_BUCKETS)
    publish.add_argument("--pack-layout", choices=("path-hash-v1", "source-directory-v1", "source-dataset-v1"),
                         help="Group new packs by original directory or the entire source dataset.")
    publish.add_argument("--pack-target-mib", type=int,
                         help="Logical size target for source-directory packs; a single file stays whole.")
    publish.add_argument("--large-file-layout", choices=("chunked-v1", "whole-file-v1"),
                         help="Policy for new large files; previously referenced chunks stay unchanged.")
    publish.add_argument(
        "--file-chunk-mib", type=int,
        help="Opt in to v2 exact large-file chunks (1–64 MiB); deploy v2 readers before shared publication.",
    )
    publish.add_argument(
        "--compression-level", type=int, default=DEFAULT_COMPRESSION_LEVEL
    )
    publish.add_argument(
        "--exclude-subtree",
        action="append",
        default=[],
        help="omit a reproducible or node-local relative subtree from the release",
    )
    publish.add_argument(
        "--maximum-file-bytes",
        type=int,
        help=(
            "include only regular files at or below this size; directories and "
            "safe symlinks remain in the inventory"
        ),
    )
    publish.add_argument("--metadata", action="append", default=[])
    publish.add_argument(
        "--max-clock-skew-seconds",
        type=int,
        default=DEFAULT_MAX_CLOCK_SKEW_SECONDS,
    )

    resolve = subparsers.add_parser("resolve", help="resolve deterministic latest")
    _add_resolution_arguments(resolve)
    resolve.add_argument("--pin", type=Path)

    status = subparsers.add_parser("status", help="show the current winner and size")
    _add_resolution_arguments(status)

    verify = subparsers.add_parser("verify", help="verify all object and file metadata")
    _add_resolution_arguments(verify)
    verify.add_argument("--materialized", type=Path)
    verify.add_argument(
        "--reconstruct-all-files", action="store_true",
        help="Stream every original file and compare its full SHA/size without materializing another dataset.",
    )
    verify.add_argument("--result-receipt", type=Path, help="New path for successful fixed-release verification evidence.")
    verify.add_argument("--progress-receipt", type=Path, help="New path for verification progress; never acceptance proof.")
    verify.add_argument(
        "--profile", action="store_true",
        help="include this process's resolution-plus-verification time and read counters",
    )

    fetch = subparsers.add_parser("fetch", help="atomically materialize a snapshot")
    _add_resolution_arguments(fetch)
    fetch.add_argument("--materialized-root")
    fetch.add_argument("--pin", type=Path)

    source_view = subparsers.add_parser("fetch-source-view",
        help="verify and assemble a fixed private compound source with its cross-root dependencies")
    _add_resolution_arguments(source_view)
    source_view.add_argument("--materialized-root", required=True)

    fetch_subtree = subparsers.add_parser(
        "fetch-subtree", help="atomically materialize one snapshot directory"
    )
    _add_resolution_arguments(fetch_subtree)
    fetch_subtree.add_argument("subtree")
    fetch_subtree.add_argument("--materialized-root")
    fetch_subtree.add_argument("--pin", type=Path)
    fetch_subtree.add_argument("--run", dest="consumer", nargs=argparse.REMAINDER,
        help="run a foreground command in a temporary verified E working set and release it on exit")

    objects = subparsers.add_parser(
        "objects", help="count stored and manifest-referenced objects; never deletes"
    )
    objects.add_argument("--sync-root")
    full_audit = subparsers.add_parser(
        "full-audit", help="hash every stored object and validate every manifest"
    )
    full_audit.add_argument("--sync-root")
    full_audit.add_argument(
        "--receipt-dir",
        type=Path,
        default=Path("/var/lib/stockagent-packed-audit/receipts"),
    )
    scratch_plan = subparsers.add_parser('metadata-scratch-plan', help='audit one failed disposable metadata index')
    scratch_plan.add_argument('scratch', type=Path)
    scratch_origin = scratch_plan.add_mutually_exclusive_group(required=True)
    scratch_origin.add_argument('--failed-attempt', type=Path)
    scratch_origin.add_argument('--empty-index', action='store_true',
                                help='require an intact empty initial producer index; never a populated index')
    scratch_plan.add_argument('--output', required=True, type=Path)
    scratch_apply = subparsers.add_parser('metadata-scratch-apply', help='retire exactly the audited disposable index')
    scratch_apply.add_argument('plan', type=Path)
    scratch_apply.add_argument('--receipt', required=True, type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == 'metadata-scratch-plan':
            from stockagent.data_sync.packed_metadata import plan_failed_metadata_scratch
            if args.output.exists() or args.output.is_symlink():
                raise ValueError('preserve the original scratch plan')
            result = plan_failed_metadata_scratch(args.scratch, args.failed_attempt, empty_index=args.empty_index)
            atomic_write_json(args.output, result)
            _print(result)
            return 0
        if args.command == 'metadata-scratch-apply':
            from stockagent.data_sync.packed_metadata import retire_failed_metadata_scratch, _scratch_document
            result = retire_failed_metadata_scratch(_scratch_document(args.plan)[0], args.receipt)
            _print(result)
            return 0
        if args.command == "init":
            root = _sync_root(args.sync_root)
            node_id = initialize_packed_layout(
                root,
                node_id=args.node_id,
                replace_ignore=args.replace_ignore,
                replace_node_id=args.replace_node_id,
            )
            _print({"sync_root": str(root.resolve()), "node_id": node_id})
            return 0
        if args.command == "publish":
            root = _sync_root(args.sync_root)
            resolved = publish_packed_snapshot(
                root,
                args.dataset,
                args.source,
                node_id=args.node_id,
                loose_file_threshold_bytes=args.loose_threshold_mib * 1024 * 1024,
                pack_buckets=args.pack_buckets,
                pack_layout=args.pack_layout,
                pack_target_bytes=(args.pack_target_mib * 1024 * 1024
                                   if args.pack_target_mib is not None else None),
                large_file_layout=args.large_file_layout,
                compression_level=args.compression_level,
                max_clock_skew_seconds=args.max_clock_skew_seconds,
                metadata=_metadata(args.metadata),
                excluded_subtrees=args.exclude_subtree,
                maximum_file_bytes=args.maximum_file_bytes,
                **({"file_chunk_bytes": args.file_chunk_mib * 1024 * 1024}
                   if args.file_chunk_mib is not None else {}),
                repo_root=REPO_ROOT,
            )
            archive = resolved.manifest["archive"]
            _print(
                {
                    "snapshot_id": resolved.manifest["snapshot_id"],
                    "manifest": str(resolved.manifest_path),
                    "manifest_sha256": resolved.manifest_sha256,
                    "head": str(resolved.head_path),
                    "source_files": resolved.manifest["source"]["files"],
                    "source_bytes": resolved.manifest["source"]["logical_bytes"],
                    "sync_objects": archive["object_count"] + 1,
                    "sync_bytes": archive["stored_bytes"],
                    "base_snapshot_id": archive.get("base_snapshot_id"),
                    "reused_files": archive.get("reused_files", 0),
                    "changed_files": archive.get("changed_files"),
                    "new_sync_objects": archive.get("new_object_count"),
                    "new_sync_bytes": archive.get("new_stored_bytes"),
                }
            )
            return 0
        if args.command in {"resolve", "status"}:
            resolved = _resolved(args)
            if getattr(args, "pin", None):
                write_packed_pin(args.pin, resolved)
            archive = resolved.manifest["archive"]
            _print(
                {
                    "snapshot_id": resolved.manifest["snapshot_id"],
                    "publisher": resolved.manifest["publisher"]["node_id"],
                    "manifest_sha256": resolved.manifest_sha256,
                    "source": resolved.manifest["source"],
                    "sync_objects": archive["object_count"] + 1,
                    "sync_bytes": archive["stored_bytes"],
                    "ignored_invalid_heads": list(resolved.diagnostics),
                }
            )
            return 0
        if args.command == "verify":
            started = time.perf_counter()
            io_before = _process_read_counters() if args.profile else None
            root = _sync_root(args.sync_root)
            for path in (args.result_receipt, args.progress_receipt):
                if path is not None and (path.exists() or path.is_symlink()):
                    raise SnapshotError("verification receipts must be new paths")
            if (args.result_receipt is not None and args.progress_receipt is not None
                    and args.result_receipt.resolve() == args.progress_receipt.resolve()):
                raise SnapshotError("verification result and progress paths must differ")
            resolved = _resolved(args)
            source_files = int(resolved.manifest["source"]["files"]) if args.reconstruct_all_files else 0
            last_progress_at, last_stage = 0.0, None

            def progress(payload: dict[str, Any]) -> None:
                nonlocal last_progress_at, last_stage
                now = time.perf_counter()
                if (now - last_progress_at < 1 and payload["stage"] == last_stage
                        and payload.get("completed_items") != payload.get("total_items")):
                    return
                last_progress_at, last_stage = now, payload["stage"]
                atomic_write_json(args.progress_receipt, {
                    **payload, "snapshot_id": resolved.manifest["snapshot_id"],
                    "manifest_sha256": resolved.manifest_sha256,
                    "elapsed_seconds": round(now - started, 3),
                    "observed_at_utc": datetime.now(UTC).isoformat(),
                    "acceptance_proof": False,
                })

            verification = verify_packed_snapshot(
                root,
                resolved,
                materialized_path=args.materialized,
                **({"reconstruct_all": True} if args.reconstruct_all_files else {}),
                **({"progress": progress} if args.progress_receipt is not None else {}),
            )
            if args.reconstruct_all_files:
                verification["full_original_file_reconstruction_verified"] = True
                verification["source_files"] = source_files
            if args.progress_receipt is not None:
                progress({"stage": "finished", "completed_items": source_files,
                          "total_items": source_files})
            if args.profile:
                io_after = _process_read_counters()
                verification["profile"] = {
                    "scope": "local_process_resolution_and_full_verify_only",
                    "elapsed_seconds": round(time.perf_counter() - started, 3),
                    "rchar_bytes": (
                        io_after["rchar"] - io_before["rchar"]
                        if io_before is not None and io_after is not None else None
                    ),
                    "read_bytes": (
                        io_after["read_bytes"] - io_before["read_bytes"]
                        if io_before is not None and io_after is not None else None
                    ),
                }
            if args.result_receipt is not None:
                if args.result_receipt.exists() or args.result_receipt.is_symlink():
                    raise SnapshotError("verification result receipt must remain a new path")
                verification["verified_at_utc"] = datetime.now(UTC).isoformat()
                verification["proof_scope"] = "selected_fixed_packed_release_not_NAS_or_full_history"
                atomic_write_json(args.result_receipt, verification)
            _print(verification)
            return 0
        if args.command == "fetch-source-view":
            from stockagent.data_sync.private_source_links import fetch_private_source_view
            root = _sync_root(args.sync_root)
            resolved = _resolved(args)
            target = fetch_private_source_view(root, Path(args.materialized_root), resolved)
            _print({"materialized_source_view": str(target), "snapshot_id": resolved.manifest["snapshot_id"],
                    "manifest_sha256": resolved.manifest_sha256})
            return 0
        if args.command == "fetch":
            root = _sync_root(args.sync_root)
            hot = _materialized_root(args.materialized_root, root)
            leased = not (args.materialized_root or os.environ.get('STOCKAGENT_MATERIALIZED_ROOT'))
            resolved = _resolved(args, require_objects=not leased)
            if leased:
                from stockagent.data_sync.materialized_cache import use_materialized_snapshot
                lease = use_materialized_snapshot(root, hot, resolved.manifest['dataset'],
                    snapshot_id=resolved.manifest['snapshot_id'], d_primary_native_pack_reads=True)
                if lease['manifest_sha256'] != resolved.manifest_sha256:
                    raise SnapshotError("E lease differs from the requested fixed manifest")
                target = Path(lease['target'])
            else:
                target = fetch_packed_snapshot(root, hot, resolved)
            if args.pin:
                write_packed_pin(args.pin, resolved)
            _print(
                {
                    "snapshot_id": resolved.manifest["snapshot_id"],
                    "materialized_path": str(target),
                    "manifest_sha256": resolved.manifest_sha256,
                }
            )
            return 0
        if args.command == "fetch-subtree":
            root = _sync_root(args.sync_root)
            if args.consumer is not None:
                if not args.consumer or args.materialized_root is not None:
                    raise SnapshotError("--run requires a command and uses the enrolled E workspace")
                resolved = _resolved(args, require_objects=False)
                with use_packed_subtree(root, resolved, args.subtree) as target:
                    if args.pin:
                        write_packed_pin(args.pin, resolved)
                    return subprocess.run(args.consumer, cwd=target, check=False).returncode
            resolved = _resolved(args)
            target = fetch_packed_subtree(
                root,
                _materialized_root(args.materialized_root),
                resolved,
                args.subtree,
            )
            if args.pin:
                write_packed_pin(args.pin, resolved)
            _print(
                {
                    "snapshot_id": resolved.manifest["snapshot_id"],
                    "materialized_path": str(target),
                    "subtree": args.subtree,
                    "manifest_sha256": resolved.manifest_sha256,
                }
            )
            return 0
        if args.command == "objects":
            root = _sync_root(args.sync_root).resolve()
            stored = {
                path.resolve()
                for path in (root / "objects").glob("*/*/*")
                if path.is_file()
            }
            referenced = referenced_packed_objects(root)
            _print(
                {
                    "stored_objects": len(stored),
                    "referenced_objects": len(referenced),
                    "unreferenced_objects": len(stored - referenced),
                    "unreferenced_bytes": sum(
                        path.stat().st_size for path in stored - referenced
                    ),
                    "deleted": 0,
                }
            )
            return 0
        if args.command == "full-audit":
            started_ns = time.time_ns()

            def progress(files: int, verified_bytes: int) -> None:
                print(
                    f"verified_files={files} verified_bytes={verified_bytes}",
                    file=sys.stderr,
                    flush=True,
                )

            result = audit_packed_store(
                _sync_root(args.sync_root), progress=progress
            )
            completed_ns = time.time_ns()
            payload = {
                **result,
                "started_ns": started_ns,
                "completed_ns": completed_ns,
            }
            args.receipt_dir.mkdir(parents=True, exist_ok=True)
            receipt = args.receipt_dir / f"packed-full-audit-{completed_ns}.json"
            atomic_write_json(receipt, payload)
            _print(payload | {"receipt": str(receipt)})
            return 0
    except (OSError, SnapshotError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    raise AssertionError(f"unhandled command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
