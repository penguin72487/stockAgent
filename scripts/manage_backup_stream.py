#!/usr/bin/env python3
"""Manage the canonical packed-to-NAS incremental backup queue."""
from __future__ import annotations

import argparse
import json
import os
import stat
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from stockagent.data_sync.backup_stream import BackupStream, capture_catalog  # noqa: E402
from stockagent.data_sync.offhost_backup import private_json  # noqa: E402
from stockagent.data_sync.desync_snapshots import SnapshotError  # noqa: E402


class _NotificationStream(BackupStream):
    """Only used by the existing timer's CLI. Its base method owns both lock spans."""

    def _save_ledger(self, ledger: dict) -> None:
        from downloader.artifact_io import iter_compact_json_bytes

        path = self.ledger_path
        try:
            initial = path.lstat()
        except FileNotFoundError:
            return super()._save_ledger(ledger)

        # Reuse is limited to an owner-private, ordinary single-link file.
        # All other shapes get exactly the normal publication path.
        if not (stat.S_ISREG(initial.st_mode) and stat.S_IMODE(initial.st_mode) == 0o600
                and initial.st_uid == os.geteuid() and initial.st_nlink == 1):
            return super()._save_ledger(ledger)

        def identity(s):
            return (s.st_dev, s.st_ino, s.st_mode, s.st_uid, s.st_gid, s.st_nlink,
                    s.st_size, s.st_mtime_ns, s.st_ctime_ns)

        def stable(stream):
            if not identity(initial) == identity(os.fstat(stream.fileno())) == identity(path.lstat()):
                raise SnapshotError("backup ledger changed under notification lock")

        def equal(stream):
            for chunk in iter_compact_json_bytes(ledger):
                view = memoryview(chunk)
                for start in range(0, len(view), 1 << 20):
                    part = view[start:start + (1 << 20)]
                    if stream.read(len(part)) != part:
                        return False
            return stream.read(2) == b"\n"

        flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_NOATIME
        with os.fdopen(os.open(path, flags), "rb") as stream:
            stable(stream)
            same = equal(stream)
            stable(stream)
            if same:
                # A prior replace could have succeeded before its directory sync.
                os.fsync(stream.fileno())
                directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
                stable(stream)
                return
        super()._save_ledger(ledger)


def _notify_class():
    if sys.platform == "linux" and sys.argv[1:] == ["notify-transport", "--idle-preflight", "--wait-for-owner"]:
        try:
            group = Path("/proc/self/cgroup").read_bytes().splitlines()
        except OSError:
            return BackupStream
        if group == [b"0::/system.slice/stockagent-backup-notify.service"]:
            return _NotificationStream
    return BackupStream


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "configs/data_sync/backup_stream.json")
    parser.add_argument("action", choices=("inventory", "cycle", "status", "register-baseline", "capture-auxiliary",
                                           "publish-recovery-requests", "notify-transport", "private-cycle"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--inspect-only", action="store_true")
    parser.add_argument("--wait-for-owner", action="store_true")
    parser.add_argument("--idle-preflight", action="store_true",
                        help="Notify only: skip ledger work while the existing scanner is busy")
    parser.add_argument("--report", type=Path)
    parser.add_argument("--delivery", type=Path)
    args = parser.parse_args()
    if args.idle_preflight and args.action != "notify-transport":
        parser.error("--idle-preflight requires notify-transport")
    config = json.loads(args.config.read_bytes())
    if args.action == "inventory":
        if not args.output or args.output.exists():
            parser.error("inventory needs a fresh output receipt")
        queue = BackupStream(config)
        queue.storage_guard()
        result = capture_catalog(queue.backup_read_root(), Path(config["publication_catalog"]),
                                 Path(config["history_disposition"]) if config.get("history_disposition") else None,
                                 include_unreferenced_objects=config.get("include_unreferenced_cold_objects", False))
        private_json(args.output, result)
        print(json.dumps({"state": "catalog_captured", "identity_sha256": result["identity_sha256"],
            "releases": len(result["releases"]), "files": len(result["files"]),
            "missing_objects": len(result["missing_objects"]), "metadata_errors": len(result["metadata_errors"])}))
    elif args.action == "status":
        print((Path(config["state_root"]) / "status.json").read_text())
    elif args.action == "register-baseline":
        if not args.report or not args.delivery:
            parser.error("baseline registration needs the relayed report and fixed source delivery")
        print(json.dumps(BackupStream(config).register_baseline(args.report, args.delivery)))
    elif args.action == "capture-auxiliary":
        print(json.dumps(BackupStream(config).refresh_auxiliary(wait_for_owner=args.wait_for_owner)))
    elif args.action == "publish-recovery-requests":
        print(json.dumps(BackupStream(config).publish_recovery_requests(wait_for_owner=args.wait_for_owner)))
    elif args.action == "notify-transport":
        try:
            queue = _notify_class()(config)
            print(json.dumps(queue.notify_transport(wait_for_owner=args.wait_for_owner,
                                                    idle_preflight=args.idle_preflight)))
        except BlockingIOError:
            print(json.dumps({"state": "existing_source_owner_busy", "operation": "transport_notification",
                              "NAS_backup_verified": False}))
            raise SystemExit(75) from None
    elif args.action == 'private-cycle':
        try:
            result = BackupStream(config).private_history_cycle(publish=not args.inspect_only,
                                                               wait_for_owner=args.wait_for_owner)
        except BlockingIOError:
            result = {'state': 'existing_source_owner_busy', 'NAS_backup_verified': False}
            print(json.dumps(result))
            raise SystemExit(75) from None
        print(json.dumps(result, ensure_ascii=False))
    else:
        try:
            result = BackupStream(config).cycle(publish=not args.inspect_only)
        except SnapshotError as error:
            if isinstance(error.__cause__, BlockingIOError):
                print(json.dumps({"state": "existing_source_owner_busy", "backup_completed": False}))
                raise SystemExit(75) from None
            raise
        print(json.dumps(result, ensure_ascii=False))
        if result["receipt_errors"] or result["auxiliary_error"] or result.get("cold_transport_cache", {}).get("errors"):
            raise SystemExit(1)


if __name__ == "__main__":
    main()
