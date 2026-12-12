"""Lightweight shared SSH transport validation; no model/training imports."""
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
from stockagent.data_sync.desync_snapshots import SnapshotError

SSH_TARGET = re.compile(r"[A-Za-z0-9_.@:-]+")
REMOTE_ABSOLUTE = re.compile(r"/[A-Za-z0-9_./-]+")
POST_QUANTUM_PROFILES = Path("/etc/stockagent/ssh-post-quantum")


def validate_ssh_target(value: str) -> str:
    target = str(value).strip()
    if not target or not SSH_TARGET.fullmatch(target) or target.startswith("-"):
        raise SnapshotError(f"unsafe SSH target: {value!r}")
    return target


def validate_remote_absolute(value: str, label: str) -> str:
    path = str(value).rstrip("/")
    pure = PurePosixPath(path)
    if not pure.is_absolute() or ".." in pure.parts or not REMOTE_ABSOLUTE.fullmatch(path):
        raise SnapshotError(f"unsafe {label}: {value!r}")
    return path


def post_quantum_ssh(target: str, port: int, identity: Path) -> list[str] | None:
    """Return the pinned client policy for the enrolled host and credential."""
    target = validate_ssh_target(target)
    path = POST_QUANTUM_PROFILES / f"{target}_{int(port)}.json"
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    except OSError as error:
        raise SnapshotError("cannot read the enrolled post-quantum SSH profile") from error
    try:
        with os.fdopen(descriptor, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_size > 8192:
                raise ValueError("profile metadata differs from enrollment")
            profile = json.loads(stream.read(8193))
        fields = {"schema_version", "target", "port", "legacy_identity", "identity", "known_hosts", "client"}
        if (not isinstance(profile, dict) or profile.keys() != fields or profile["schema_version"] != 1
                or profile["target"] != target or profile["port"] != int(port)):
            raise ValueError("profile endpoint differs from enrollment")
        if str(identity.resolve()) != profile["legacy_identity"]:
            return None
        client, key, known = (Path(validate_remote_absolute(profile[name], name))
                              for name in ("client", "identity", "known_hosts"))
        for item in (client, key, known):
            meta = item.lstat()
            if (not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid()
                    or meta.st_mode & (0o022 if item == client else 0o077)):
                raise ValueError(f"unsafe enrolled SSH member {item.name}")
        if not os.access(client, os.X_OK):
            raise ValueError("enrolled SSH client is not executable")
    except (OSError, TypeError, ValueError) as error:
        raise SnapshotError("invalid enrolled post-quantum SSH profile") from error
    return [str(client), "-F", "/dev/null", "-p", str(int(port)), "-i", str(key),
            "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
            "-o", "StrictHostKeyChecking=yes", "-o", f"UserKnownHostsFile={known}",
            "-o", "GlobalKnownHostsFile=/dev/null", "-o", "UpdateHostKeys=no",
            "-o", "ControlMaster=no", "-o", "ControlPath=none",
            "-o", "KexAlgorithms=mlkem768x25519-sha256",
            "-o", "Ciphers=chacha20-poly1305@openssh.com,aes256-gcm@openssh.com",
            "-o", "HostKeyAlgorithms=ssh-mldsa44-ed25519", "-o", "PubkeyAcceptedAlgorithms=ssh-mldsa44-ed25519"]


def ssh_base(identity_file: Path, port: int, *, target: str | None = None) -> list[str]:
    identity = identity_file.resolve()
    if not identity.is_file() or identity.is_symlink():
        raise SnapshotError(f"SSH identity is not a regular file: {identity}")
    if identity.stat().st_mode & 0o077:
        raise SnapshotError(f"SSH identity permissions must be 0600 or stricter: {identity}")
    if not 1 <= int(port) <= 65535:
        raise SnapshotError(f"invalid SSH port: {port}")
    if target is not None and (enrolled := post_quantum_ssh(target, port, identity)):
        return [*enrolled, "-o", "ConnectTimeout=15"]
    return ["ssh", "-i", str(identity), "-p", str(int(port)), "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "ConnectTimeout=15"]
