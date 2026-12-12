#!/usr/bin/env python3
"""Install startup ordering for the single service-placement operator.

Existing service bodies and running processes are preserved. The dependency
applies to their next start; initial placement retains the original owner gate,
while reboot replay must restore the enrolled control mounts before startup.
"""
import argparse
import json
from pathlib import Path
import shlex
import subprocess

from stockagent.data_sync.desync_snapshots import atomic_write_bytes

UNIT = "stockagent-service-layout.service"
ORDERING = b"[Unit]\nRequires=stockagent-service-layout.service\nAfter=stockagent-service-layout.service\n"
SOURCE_OBSERVER = "stockagent-monitor-source-events.service"
MINUTE_HANDOFF = "stockagent-minute-source-handoff-boot.service"
WORKSPACE_HANDOFF = "stockagent-workspace-source-handoff-boot.service"
DISCORD_GATEWAY = "stockagent-discord-bot.service"
MODEL_BUNDLE_OWNER = "stockagent-tw-day-trade-simulation.service"
MODEL_BUNDLE_DROP_IN = "42-service-model-bundle.conf"
DATA_READERS = frozenset({DISCORD_GATEWAY, MODEL_BUNDLE_OWNER,
                         "stockagent-tw-overnight-simulation.service", "stockagent-public-dashboards.service",
                         SOURCE_OBSERVER})
WORKSPACE_WRITERS = frozenset({
    "stockagent-data-cache-gc.service", "stockagent-keyed-public-catalogs.service",
    "stockagent-openbb-archive.service", "stockagent-public-economic-history.service",
    "stockagent-taifex-rules.service", "stockagent-training-history.service",
    "stockagent-registered-data-daily.service", "stockagent-registered-data-intraday.service",
    "stockagent-registered-data-backfill.service", "stockagent-registered-data-features.service",
    "stockagent-registered-data-crypto-daily.service",
})
DATA_MOUNTS = ("stockagent-e-workspace-mount.service", "root-stockAgent-data_finlab.mount",
               "root-stockAgent-data_finmind.mount", "root-stockAgent-data_tej.mount")
DATA_ORDERING = ("[Unit]\nWants=" + " ".join(DATA_MOUNTS) + "\nAfter="
                 + " ".join(DATA_MOUNTS) + "\n").encode()
SOURCE_OBSERVER_ORDERING = DATA_ORDERING.replace(b"\nWants=", b"\nRequires=", 1)
E_WORKSPACE = Path("/srv/stockagent-workspace")
WORKSPACE_ORDERING = f"[Unit]\nRequires={DATA_MOUNTS[0]}\nAfter={DATA_MOUNTS[0]}\n".encode()
E_BUNDLE_ORDERING = DATA_ORDERING + f"Requires={DATA_MOUNTS[0]}\n".encode()
WORKSPACE_RETRY = b"[Service]\nRestart=on-failure\nRestartSec=15s\nRestartSteps=4\nRestartMaxDelaySec=1min\n"
MINUTE_RETRY = WORKSPACE_RETRY + b"RestartPreventExitStatus=1 2\n"
HANDOFF_ORDERING = f"[Unit]\nWants={MINUTE_HANDOFF}\nAfter={MINUTE_HANDOFF}\n".encode()


def source_observer_mount_recovery(root: Path, readers=()) -> bytes:
    launcher = root / "scripts/start_enabled_services.sh"
    owners = " ".join((SOURCE_OBSERVER, *sorted(readers)))
    return WORKSPACE_RETRY + (f'ExecStartPost=-/usr/bin/bash "{launcher}" {owners}\n').encode()


def _managed_workspace_recovery(root: Path, previous: bytes) -> bool:
    if previous == source_observer_mount_recovery(root).replace(WORKSPACE_RETRY, b"[Service]\n", 1):
        return True
    prefix = source_observer_mount_recovery(root).removesuffix(b"\n")
    if not previous.startswith(prefix + b" "):
        return previous == prefix + b"\n"
    try:
        readers = previous[len(prefix):].decode("ascii").split()
    except UnicodeDecodeError:
        return False
    return (len(readers) == len(set(readers))
            and set(readers) <= (DATA_READERS - {SOURCE_OBSERVER}) | {MINUTE_HANDOFF}
            and previous == source_observer_mount_recovery(root, readers))


def _data_reader_ordering(unit: str, bundle: Path) -> bytes:
    if unit == SOURCE_OBSERVER:
        return SOURCE_OBSERVER_ORDERING
    if bundle.exists():
        # systemd creates missing bind destinations before any ExecStartPre.
        # A failed optional E start would create this tree on the C filesystem.
        for line in bundle.read_text().splitlines():
            name, _, value = line.strip().partition("=")
            if name != "BindReadOnlyPaths":
                continue
            for binding in shlex.split(value):
                source, *destination = binding.lstrip("-").split(":", 2)
                target = Path(destination[0] if destination else source)
                if target.is_relative_to(E_WORKSPACE):
                    return E_BUNDLE_ORDERING
    return DATA_ORDERING


def install(root: Path, systemd: Path, *, apply: bool = False) -> dict:
    root, systemd = root.resolve(strict=True), systemd.resolve(strict=True)
    body = (root / "deploy/systemd" / (UNIT + ".in")).read_text().replace("@REPO_ROOT@", str(root)).encode()
    files = {systemd / UNIT: body}
    ordered_units, data_readers = 0, 0
    e_bundle_readers = []
    workspace_writers = 0
    enrolled_data_mounts = all((systemd / name).is_file() for name in DATA_MOUNTS)
    original_bundle = systemd / (MODEL_BUNDLE_OWNER + ".d") / MODEL_BUNDLE_DROP_IN
    gateway_bundle = systemd / (DISCORD_GATEWAY + ".d") / MODEL_BUNDLE_DROP_IN
    share_model_bundle = (enrolled_data_mounts and (systemd / DISCORD_GATEWAY).is_file()
                          and original_bundle.is_file())
    if share_model_bundle:
        if original_bundle.resolve() != original_bundle:
            raise ValueError("original model bundle drop-in is redirected")
        if (gateway_bundle.parent.exists() and gateway_bundle.parent.resolve() != gateway_bundle.parent
                or gateway_bundle.is_symlink() and gateway_bundle.readlink() != original_bundle
                or gateway_bundle.exists() and not gateway_bundle.is_symlink()):
            raise ValueError("existing unrelated Gateway model bundle must be reviewed")
    for unit in sorted(systemd.glob("stockagent*.service")):
        if unit.name != UNIT:
            dropins = systemd / (unit.name + ".d")
            files[dropins / "30-service-storage-layout.conf"] = ORDERING
            ordered_units += 1
            if enrolled_data_mounts and unit.name in DATA_READERS:
                bundle = (original_bundle if unit.name == DISCORD_GATEWAY and share_model_bundle
                          else dropins / MODEL_BUNDLE_DROP_IN)
                ordering = _data_reader_ordering(unit.name, bundle)
                files[dropins / "35-service-data-volume-order.conf"] = ordering
                if ordering == E_BUNDLE_ORDERING:
                    e_bundle_readers.append(unit.name)
                data_readers += 1
            if unit.name in WORKSPACE_WRITERS and (systemd / DATA_MOUNTS[0]).is_file():
                files[dropins / "35-service-data-volume-order.conf"] = WORKSPACE_ORDERING
                workspace_writers += 1
    observer_order = systemd / (SOURCE_OBSERVER + ".d") / "35-service-data-volume-order.conf"
    recovery = systemd / (DATA_MOUNTS[0] + ".d") / "45-source-event-observer-recovery.conf"
    if (systemd / MINUTE_HANDOFF).is_file() and (systemd / DATA_MOUNTS[0]).is_file():
        e_bundle_readers.append(MINUTE_HANDOFF)
        files[systemd / (MINUTE_HANDOFF + ".d") / "35-priority-minute-retry.conf"] = MINUTE_RETRY
        if (systemd / WORKSPACE_HANDOFF).is_file():
            files[systemd / (WORKSPACE_HANDOFF + ".d") / "35-priority-minute-order.conf"] = HANDOFF_ORDERING
    if observer_order in files or e_bundle_readers or workspace_writers:
        # Failed dependencies cancel jobs before their own Restart takes
        # effect. Requeue the same enabled readers after E is verified.
        files[recovery] = source_observer_mount_recovery(root, e_bundle_readers)
    # Only the exact previously managed unit may upgrade in place. Unrelated
    # service bodies/drop-ins still require review and are never overwritten.
    prior_body = body.replace(b"StartLimitIntervalSec=0\n", b"").replace(
        b"Restart=on-failure\nRestartSec=5s\n", b"")
    for path, content in files.items():
        previous = path.read_bytes() if path.exists() else None
        managed_upgrade = ((path == systemd / UNIT and previous == prior_body)
                           or (path == observer_order and previous == DATA_ORDERING)
                           or (path == recovery and previous is not None and _managed_workspace_recovery(root, previous))
                           or (path.name == "35-service-data-volume-order.conf"
                               and path.parent.name.removesuffix(".d") in DATA_READERS
                               and {previous, content} == {DATA_ORDERING, E_BUNDLE_ORDERING}))
        if path.is_symlink() or (previous is not None and previous != content and not managed_upgrade):
            raise ValueError("existing unrelated placement installation must be reviewed: " + str(path))
        if path.parent.exists() and path.parent.resolve() != path.parent:
            raise ValueError("placement unit parent is redirected")
    if apply:
        for path, content in files.items():
            path.parent.mkdir(mode=0o755, exist_ok=True)
            if not path.exists() or path.read_bytes() != content:
                atomic_write_bytes(path, content)
                path.chmod(0o644)
        if share_model_bundle and not gateway_bundle.is_symlink():
            # Maintenance enters the running Gateway's mount namespace. Use
            # the exact bundle owned by the trading unit, with no copied model
            # files, selector changes, or diverging mount configuration.
            gateway_bundle.symlink_to(original_bundle)
        subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=60)
        subprocess.run(["systemctl", "enable", UNIT], check=True, timeout=30)
    return {"contract": "stockagent.service_storage_startup_order.v1", "apply": apply,
            "ordered_units": ordered_units, "data_readers_ordered": data_readers,
            "discord_model_bundle_shared": share_model_bundle,
            "workspace_writers_ordered": workspace_writers,
            "running_services_restarted": 0,
            "unit": str(systemd / UNIT)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--systemd", type=Path, default=Path("/etc/systemd/system"))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    print(json.dumps(install(args.root, args.systemd, apply=args.apply)))
