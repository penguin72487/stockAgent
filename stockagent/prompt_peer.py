"""Bind Codex history and skill operations to the enrolled training instance."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import re
import shlex
import subprocess

from stockagent.live.training_live import read_training_live_snapshot
from stockagent.live.training_monitor import read_training_monitor_snapshot
from stockagent.remote_ssh import ssh_base, validate_ssh_target


@dataclass(frozen=True)
class PromptPeer:
    target: str
    port: int
    instance: str | None
    route: str
    options: list[str]

    def command(self, program: str) -> list[str]:
        if self.instance:
            guard = (f'test "${{CONTAINER_ID:-}}" = {self.instance} || exit 21; '
                     'test -f /root/stockAgent/AGENTS.md && test ! -L /root/stockAgent || exit 22; ')
            program = guard + program
        return [*self.options, self.target, program]

    def identity(self) -> dict:
        binding = {"target": self.target, "port": self.port}
        if self.instance:
            binding["instance_id"] = self.instance
        return binding


def add_peer_arguments(parser):
    parser.add_argument("--expect-instance", help="Require this Vast container ID before reading or writing")
    parser.add_argument("--ssh-target", help="Explicit SSH override; defaults to the current training enrollment")
    parser.add_argument("--ssh-port", type=int)
    parser.add_argument("--identity-file", type=Path)


def _private_file(path: Path) -> None:
    meta = path.lstat()
    if path.resolve() != path or not path.is_file() or meta.st_uid != os.geteuid() or meta.st_mode & 0o077:
        raise ValueError(f"invalid training SSH enrollment file: {path.name}")


def _fields(path: Path, names: set[str]) -> dict[str, str]:
    """Read only named transport fields from the owner's literal assignments."""
    _private_file(path)
    fields = {}
    for line in path.read_text().splitlines():
        name, _, raw = line.partition("=")
        if name in names:
            values = shlex.split(raw, comments=True)
            if name in fields or len(values) != 1:
                raise ValueError(f"invalid training SSH setting: {name}")
            fields[name] = values[0]
    if fields.keys() != names:
        raise ValueError(f"incomplete training SSH enrollment in {path.name}")
    return fields


def training_instance(monitor: Path) -> str:
    queue = read_training_monitor_snapshot(monitor / "status.json")
    live = read_training_live_snapshot(monitor / "live.json")
    node = (queue["view"] or {}).get("remote_node", "")
    match = re.fullmatch(r"vast-([1-9][0-9]{0,11})", node or "")
    rows = [row for row in live["nodes"] if row["node"] == node]
    if not match or len(rows) != 1 or "fresh" not in (queue["feed_state"], rows[0]["state"]):
        raise ValueError("live trainers and queue do not identify an available enrolled Vast instance")
    return match[1]


def resolve_peer(args, *, monitor=Path("/var/lib/stockagent-training-monitor"),
                 enrollment=Path("/etc/stockagent")) -> PromptPeer:
    expected = args.expect_instance
    if expected is not None and not re.fullmatch(r"[1-9][0-9]{0,11}", expected):
        raise ValueError("invalid expected Vast instance")
    if any(value is not None for value in (args.ssh_target, args.ssh_port, args.identity_file)):
        if not (args.ssh_target and args.ssh_port and args.identity_file):
            raise ValueError("explicit SSH needs --ssh-target, --ssh-port and --identity-file together")
        target = validate_ssh_target(args.ssh_target)
        options = ssh_base(args.identity_file, args.ssh_port, target=target)
        return PromptPeer(target, args.ssh_port, expected, "explicit", [*options, "-o", "StrictHostKeyChecking=yes"])

    instance = training_instance(monitor)
    if expected and instance != expected:
        raise ValueError("training instance changed since the previous operation")
    directory = enrollment / f"training-observer-vast{instance}"
    fields = _fields(directory / "queue-observer.env", {
        "STOCKAGENT_TRAINING_MONITOR_SSH_TARGET", "STOCKAGENT_TRAINING_MONITOR_SSH_PORT",
        "STOCKAGENT_TRAINING_MONITOR_SSH_IDENTITY", "STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID",
        "STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG", "STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET",
    })
    target = validate_ssh_target(fields["STOCKAGENT_TRAINING_MONITOR_SSH_TARGET"])
    profile = Path(fields["STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG"])
    if (instance != fields["STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID"]
            or target != fields["STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET"]
            or not re.fullmatch(r"root@[A-Za-z0-9.-]+", target) or profile != directory / "ssh.conf"):
        raise ValueError("training SSH enrollment disagrees with the selected instance")
    _private_file(profile)
    known_hosts = directory / "known_hosts"
    _private_file(known_hosts)
    identity = Path(fields["STOCKAGENT_TRAINING_MONITOR_SSH_IDENTITY"])
    port = int(fields["STOCKAGENT_TRAINING_MONITOR_SSH_PORT"])
    options = ssh_base(identity, port)
    # Keep the training observer's host key, but never borrow its control
    # connection for a skill installation. The relay pins the same key.
    host = target.split("@", 1)[1]
    options.extend(["-T", "-F", str(profile), "-o", "ControlPath=none", "-o", "ControlMaster=no",
                    "-o", "StrictHostKeyChecking=yes", "-o", "IdentityAgent=none",
                    "-o", "GlobalKnownHostsFile=/dev/null", "-o", f"UserKnownHostsFile={known_hosts}",
                    "-o", f"HostKeyAlias=[{host}]:{port}", "-o", "UpdateHostKeys=no",
                    "-o", "ClearAllForwardings=yes"])
    peer = PromptPeer(target, port, instance, "direct", options)
    # Select a route with a read-only challenge. Never replay an ambiguous write.
    if _probe(peer):
        return peer
    relay_file = directory / "transport.env"
    if relay_file.is_file():
        relay = _fields(relay_file, {"STOCKAGENT_TRAINING_OBSERVER_RELAY", "STOCKAGENT_TRAINING_OBSERVER_RELAY_PORT"})
        address = relay["STOCKAGENT_TRAINING_OBSERVER_RELAY"]
        relay_port = int(relay["STOCKAGENT_TRAINING_OBSERVER_RELAY_PORT"])
        if not re.fullmatch(r"[A-Za-z0-9.-]+", address) or not 1 <= relay_port <= 65535:
            raise ValueError("invalid enrolled Vast relay")
        fallback = options.copy()
        fallback[fallback.index("-p") + 1] = str(relay_port)
        peer = PromptPeer(target, port, instance, "relay", [*fallback, "-o", f"HostName={address}"])
        if _probe(peer):
            return peer
    raise ValueError(f"no reachable enrolled SSH route for training instance {instance}")


def _probe(peer: PromptPeer) -> bool:
    try:
        result = subprocess.run(peer.command('printenv CONTAINER_ID'), stdin=subprocess.DEVNULL,
                                text=True, capture_output=True, timeout=22)
    except subprocess.TimeoutExpired:
        return False
    if result.returncode == 255:
        return False
    if result.returncode or result.stdout.splitlines()[-1:] != [peer.instance]:
        raise ValueError(f"Vast instance or StockAgent workspace mismatch on {peer.route} route")
    return True
