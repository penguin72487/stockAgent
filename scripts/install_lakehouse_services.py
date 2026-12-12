#!/usr/bin/env python3
"""Install the enrolled lifecycle owners; never restart an active owner."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, atomic_write_text
from scripts.observe_lakehouse_export import CATALOG_OVERLAY, CATALOG_SDK, CATALOG_WHEEL_LOCK
from stockagent.control.lakehouse import configuration, guard

CATALOG_OBSERVER = 'stockagent-catalog-export-observer'


def known_catalog_observer_units(body):
    """Allow only the exact prior runtime enrollments and startup deadlines."""
    runtime = f'Environment=STOCKAGENT_CATALOG_OBSERVER_SDK={CATALOG_SDK}\n'
    variants = (body, body.replace(runtime, ''),
                body.replace(runtime, f'Environment=PYTHONPATH={CATALOG_OVERLAY}\n' + runtime))
    return set(variants) | {text.replace('TimeoutStartSec=45\n','TimeoutStartSec=20\n') for text in variants}


def install_catalog_observer_sdk():
    """Publish the hash-pinned packages on C for the read-only observer only."""
    overlay = CATALOG_OVERLAY
    digest = hashlib.sha256(CATALOG_WHEEL_LOCK.read_bytes()).hexdigest()
    marker = overlay / '.wheel-lock.sha256'
    if overlay.is_symlink() or overlay.parent.resolve() != overlay.parent:
        raise ValueError('catalog observer SDK path is redirected')
    if overlay.exists():
        if marker.is_symlink() or not marker.is_file() or marker.read_text().strip() != digest:
            raise ValueError('existing catalog observer SDK does not match its wheel lock')
        return
    overlay.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=overlay.parent, prefix='.install-catalog-observer-') as temporary:
        candidate = Path(temporary) / 'packages'
        subprocess.run(['bash', str(ROOT / 'scripts/run_lakehouse_control.sh'), 'python', '-m', 'pip',
                        '--isolated', 'install', '--index-url', 'https://pypi.org/simple', '--require-hashes',
                        '--only-binary=:all:', '--no-deps', '--no-cache-dir', '--no-compile',
                        '--root-user-action=ignore', '--target', str(candidate), '-r', str(CATALOG_WHEEL_LOCK)],
                       check=True, timeout=180)
        if hashlib.sha256(CATALOG_WHEEL_LOCK.read_bytes()).hexdigest() != digest:
            raise ValueError('catalog observer wheel lock changed during installation')
        atomic_write_text(candidate / marker.name, digest + '\n', durable=True)
        candidate.rename(overlay)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--catalog-observer-only', action='store_true',
                        help='install only the read-only catalog observer and its pinned SDK overlay')
    args = parser.parse_args()
    c = configuration()
    guard(c)
    if os.geteuid() != 0 or not re.fullmatch(r'[A-Za-z0-9/._-]+', str(ROOT)):
        raise ValueError('local root owner and safely rendered repository required')
    names = ('stockagent-storage-lifecycle.service', 'stockagent-lifecycle-control-backup.service',
             'stockagent-lifecycle-control-backup.timer', 'stockagent-lake-transport-gc.service',
             'stockagent-lake-transport-gc.timer')
    if args.catalog_observer_only:
        names = (CATALOG_OBSERVER + '.service', CATALOG_OBSERVER + '.timer')
        bodies = {name: (ROOT / 'deploy/systemd' / name).read_text().replace('/root/stockAgent', str(ROOT))
                  for name in names}
    else:
        bodies = {name: (ROOT / 'deploy/systemd' / (name + '.in')).read_text().replace('__REPO_ROOT__', str(ROOT))
                  for name in names}
    for name in names:
        path = Path('/etc/systemd/system') / name
        if args.catalog_observer_only:
            current = path.read_text() if path.is_file() else None
            if path.is_symlink() or (path.exists() and current not in known_catalog_observer_units(bodies[name])):
                raise ValueError('preserve an unknown installed catalog observer unit')
            continue
        known_start = 'ExecStart=/bin/bash ' + str(ROOT) + '/scripts/run_lakehouse_control.sh '
        if path.is_symlink() or (path.exists() and not (known_start in path.read_text()
            or (name.endswith('.timer') and ('Description=Resume lifecycle SQL encrypted backup' in path.read_text()
                                             or 'Description=Periodic encrypted backup of lakehouse lifecycle controls' in path.read_text()
                                             or 'Description=Bounded retirement of exact NAS-accepted immutable transport waves' in path.read_text())))):
            raise ValueError('preserve an unknown installed lifecycle unit')
    result = {'applied': False, 'owners': list(names), 'active_owners_restarted': False}
    if args.apply:
        if args.catalog_observer_only:
            install_catalog_observer_sdk()
        backup = Path(c['state_root']) / ('unit-backups-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
        backup.mkdir(mode=0o700)
        before = {}
        try:
            for name, body in bodies.items():
                path = Path('/etc/systemd/system') / name
                before[path] = path.read_bytes() if path.exists() else None
                if before[path] is not None:
                    (backup / name).write_bytes(before[path])
                atomic_write_text(path, body)
                path.chmod(0o644)
            subprocess.run(['systemd-analyze', 'verify', '--man=no', *map(str, before)], capture_output=True, check=True, timeout=30)
            subprocess.run(['systemctl', 'daemon-reload'], check=True)
        except Exception:
            for path, data in before.items():
                if data is None:
                    path.unlink(missing_ok=True)
                else:
                    path.write_bytes(data)
            subprocess.run(['systemctl', 'daemon-reload'], check=True)
            raise
        enabled = ([CATALOG_OBSERVER + '.timer'] if args.catalog_observer_only else
                   ['stockagent-storage-lifecycle.service', 'stockagent-lifecycle-control-backup.timer',
                    'stockagent-lake-transport-gc.timer'])
        subprocess.run(['systemctl', 'enable', '--now', *enabled], check=True)
        result['applied'] = True
        receipt = 'catalog-observer-units.json' if args.catalog_observer_only else 'lifecycle-units.json'
        atomic_write_json(Path(c['state_root']) / receipt, result)
    print(json.dumps(result))


if __name__ == '__main__':
    main()
