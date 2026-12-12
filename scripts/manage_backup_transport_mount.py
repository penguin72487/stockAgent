#!/usr/bin/env python3
"""Mount only the enrolled E transport; never create a C fallback."""
import argparse
import subprocess

from stockagent.data_sync.transport_placement import CANONICAL, backing, check_transport, placement
from stockagent.data_sync.workspace_volume import check


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("--check", "--check-mount", "--mount", "--unmount"))
    # Preserve the shell entrypoint's existing --command ABI.
    import sys
    command = sys.argv[1] if len(sys.argv) == 2 else ""
    if command not in ("--check", "--check-mount", "--mount", "--unmount"):
        p.error("expected --check, --check-mount, --mount or --unmount")
    if CANONICAL.is_mount():
        check_transport(physical=command != '--check-mount')
        if command == "--unmount":
            subprocess.run(["umount", str(CANONICAL)], check=True)
        return
    if command == "--unmount":
        return
    if command in ('--check', '--check-mount'):
        raise ValueError("E transport is not mounted")
    root = backing(guard=False)
    check(physical=True)
    marker = root / '.transport-owner.json'
    if root.is_symlink() or marker.is_symlink() or marker.read_bytes() != placement()[1]:
        raise ValueError('E transport has not completed its fixed migration')
    if CANONICAL.is_symlink() or not CANONICAL.is_dir():
        raise ValueError('invalid original sender mountpoint')
    # The original sender path must expose the enrolled E directory.
    subprocess.run(['mount', '--bind', str(root), str(CANONICAL)], check=True)
    check_transport()


if __name__ == "__main__":
    main()
