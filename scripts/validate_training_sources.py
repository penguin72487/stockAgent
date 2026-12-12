"""Named source gates used by the existing canonical release publisher."""
from __future__ import annotations

import argparse
from collections import OrderedDict
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from threading import Lock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.data_sync.desync_snapshots import atomic_write_json, sha256_file, SnapshotError
from stockagent.data_sync.source_validation import audit_stock_minute_source, verify_minute_release_receipt
from stockagent.data_sync.source_validation import signature
from stockagent.data_sync.source_validation import validator_identity, read_object
from stockagent.data_sync.minute_catalog_validation import validate_stock_minute_catalog


def tree_signature(root):
    """Catch source bytes/receipts changing after validation, even with old mtimes.

    This is a local native-stat guard, not the content/SHA transport proof. The
    publisher still validates its complete inventory before committing a head.
    """
    root = Path(root)
    digest = hashlib.sha256()
    selected = root.resolve(strict=True)
    pending = [(os.fspath(root), '')]
    while pending:
        directory, relative = pending.pop()
        # Reuse one DirEntry stat instead of creating several Path objects
        # and issuing lstat/stat repeatedly for each ordinary file. Directory
        # traversal and record serialization retain the original byte order.
        with os.scandir(directory) as iterator:
            children = sorted(iterator, key=lambda row: row.name)
        directories = []
        for entry in children:
            name = relative+'/'+entry.name if relative else entry.name
            info = entry.stat(follow_symlinks=False)
            if stat.S_ISLNK(info.st_mode):
                path = Path(entry.path)
                target = path.resolve(strict=True)
                if target.is_dir():
                    raise SnapshotError('validation cannot skip a symlinked source directory')
                if not target.is_relative_to(selected):
                    raise SnapshotError(f'validation member escapes source: {path}')
                info = entry.stat(follow_symlinks=True)
            elif stat.S_ISDIR(info.st_mode):
                directories.append((entry.path, name))
                continue
            digest.update(json.dumps([name, [info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns]], separators=(',', ':')).encode())
            digest.update(b'\n')
        pending.extend(reversed(directories))
    return digest.hexdigest()


# Process-local only. Every hit still takes a fresh full native tree signature
# and hashes the controls. This saves repeated JSON/catalog decoding while the
# publisher holds its source lease; it is neither a TTL nor an unlink proof.
_SOURCE_IDENTITIES = OrderedDict()
_SOURCE_IDENTITY_CACHE_SIZE = 8
_SOURCE_IDENTITY_LOCK = Lock()


def _root(entry, repo_root):
    raw = Path(entry['source'])
    return raw if raw.is_absolute() else repo_root / raw


def _identity(entry, repo_root):
    root = _root(entry, repo_root)
    kind = entry['validation_gate']['kind']
    if kind == 'stock_minute_source':
        data = {'summary': sha256_file(root / 'download_summary.json'),
                'report': sha256_file(root / 'download_report.csv')}
    elif kind == 'stock_minute_dataset':
        data = {'manifest': sha256_file(root / 'manifest.json')}
        raw = Path(entry['validation_gate']['calendar_root'])
        calendar = raw if raw.is_absolute() else repo_root/raw
        data['official_calendar'] = {name: sha256_file(calendar/name) for name in (
            'twse_taiex_ohlc.parquet', 'twse_taiex_ohlc.summary.json')}
    else:
        raise SnapshotError(f'unknown source validation gate: {kind}')
    data['native_tree_signature'] = tree_signature(root)
    key = (str(root.absolute()), kind, json.dumps(data, sort_keys=True))
    with _SOURCE_IDENTITY_LOCK:
        cached = _SOURCE_IDENTITIES.get(key)
        if cached is not None:
            _SOURCE_IDENTITIES.move_to_end(key)
            return cached
    if kind == 'stock_minute_source':
        from scripts.shioaji_minute_backfill_state import source_fingerprint
        data['members'] = source_fingerprint(root)
        # A first parse may be long; never cache a catalog read across source
        # mutation under the earlier generation. Subsequent unchanged guards
        # keep their full native scan without reparsing those same JSON bytes.
        if (tree_signature(root) != data['native_tree_signature']
                or sha256_file(root/'download_summary.json') != data['summary']
                or sha256_file(root/'download_report.csv') != data['report']):
            raise SnapshotError('source changed during semantic identity capture')
    identity = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
    with _SOURCE_IDENTITY_LOCK:
        _SOURCE_IDENTITIES[key] = identity
        _SOURCE_IDENTITIES.move_to_end(key)
        while len(_SOURCE_IDENTITIES) > _SOURCE_IDENTITY_CACHE_SIZE:
            _SOURCE_IDENTITIES.popitem(last=False)
    return identity


def verify_unchanged(entry, proof, *, repo_root=ROOT):
    if _identity(entry, repo_root) != proof['identity']:
        raise SnapshotError('validated source identity changed before publication')


def _validator_dependencies(kind):
    """Hash implementations without importing their numerical dependencies."""
    names = ['scripts/validate_training_sources.py', 'scripts/runtime_env.sh',
             'stockagent/data_sync/source_validation.py',
             'stockagent/data_sync/minute_catalog_validation.py']
    if kind == 'stock_minute_source':
        names.extend(['downloader/download_shioaji_tw_minute_kbars.py',
                      'scripts/shioaji_minute_backfill_state.py',
                      'downloader/stock_volume_units.py'])
    elif kind == 'stock_minute_dataset':
        names.extend(['scripts/audit_shioaji_tw_minute_dataset.py',
            'scripts/build_shioaji_tw_minute_dataset.py',
            'stockagent/data/tw_price_rules.py',
            'stockagent/data/tw_exchange_price_classification.py',
            'downloader/stock_volume_units.py', 'downloader/download_tw_public_data.py'])
    else:
        raise SnapshotError(f'unknown source validation gate: {kind}')
    return [ROOT / name for name in names]


def _semantic_audit(entry, repo_root, state):
    """Run the original auditors, never a reduced storage-role substitute."""
    root, gate = _root(entry, repo_root), entry['validation_gate']
    if gate['kind'] == 'stock_minute_source':
        result = audit_stock_minute_source(root, state / 'files.sqlite3')
        result['terminal_catalog'] = validate_stock_minute_catalog(root, state / 'catalog.sqlite3')
        return result
    if gate['kind'] != 'stock_minute_dataset':
        raise SnapshotError(f"unknown source validation gate: {gate['kind']}")
    raw = Path(gate['calendar_root'])
    calendar = raw if raw.is_absolute() else repo_root / raw
    audit_path = state / 'semantic_audit.json'
    try:
        subprocess.run([sys.executable, str(ROOT / 'scripts/audit_shioaji_tw_minute_dataset.py'),
            '--dataset-root', str(root), '--all-partitions', '--calendar-root', str(calendar),
            '--verification-cache', str(state / 'files.sqlite3'), '--output', str(audit_path)],
            check=True, cwd=repo_root, stdout=sys.stderr)
    except subprocess.CalledProcessError as exc:
        raise SnapshotError(f'source semantic validation failed: {entry["dataset"]}') from exc
    return verify_minute_release_receipt(root, audit_path)


def _audit_with_runtime(entry, repo_root, state):
    if all(importlib.util.find_spec(name) is not None for name in ('numpy', 'polars')):
        return _semantic_audit(entry, repo_root, state)
    # The locked storage role deliberately excludes acquisition/ML packages.
    # Only its fixed semantic auditor uses the existing native data runtime;
    # the storage process keeps its own runtime, source lock and before/after
    # identity guards. No dependency installation, provider call or training.
    environment = dict(os.environ)
    for name in ('PYTHON_BIN', 'FINTECH_ENV_PATH'):
        environment.pop(name, None)
    command = ['bash', '-c', 'source "$1/scripts/runtime_env.sh"; '
        'run_fintech_python "$1/scripts/validate_training_sources.py" '
        '--audit-entry-stdin --repo-root "$2"', 'source-semantic-audit', str(ROOT), str(repo_root)]
    try:
        completed = subprocess.run(command, input=json.dumps(entry), text=True,
            stdout=subprocess.PIPE, check=True, cwd=repo_root, env=environment)
    except subprocess.CalledProcessError as exc:
        raise SnapshotError(f'canonical data-runtime semantic audit failed: {entry["dataset"]}; '
                            f'exit={exc.returncode}; source remains unaccepted') from exc
    # Audit progress goes to stderr in the fixed child; stdout is one result.
    value = json.loads(completed.stdout)
    if (not isinstance(value, dict) or value.get('contract') != 'source_semantic_audit_result_v1'
            or value.get('dataset') != entry['dataset'] or not isinstance(value.get('result'), dict)):
        raise SnapshotError('semantic auditor returned an unrelated or incomplete result')
    return value['result']


def validate_catalog_source(entry, *, repo_root=ROOT):
    gate = entry['validation_gate']
    before = _identity(entry, repo_root)
    state = repo_root / 'artifacts/operations/source_validation' / entry['dataset']
    state.mkdir(parents=True, exist_ok=True)
    validator_sha = validator_identity(*_validator_dependencies(gate['kind']))
    latest = state/'latest.json'
    if latest.is_file():
        previous = read_object(latest)
        if (previous.get('identity') == before and previous.get('validator_sha256') == validator_sha
                and previous.get('gate') == gate):
            # Exact native tree identity and unchanged validator contracts make
            # the previously full semantic proof reusable. Not an mtime-only
            # shortcut; publisher still checks cold content and its inventory.
            verify_unchanged(entry, previous, repo_root=repo_root)
            return previous
    result = _audit_with_runtime(entry, repo_root, state)
    proof = {'contract': 'catalog_source_semantic_validation_v1', 'identity': before,
             'validator_sha256': validator_sha, 'gate': gate,
             'dataset': entry['dataset'], 'result': result}
    verify_unchanged(entry, proof, repo_root=repo_root)
    atomic_write_json(state / 'latest.json', proof)
    return proof


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dataset', nargs='?')
    parser.add_argument('--audit-entry-stdin', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--repo-root', type=Path, default=ROOT, help=argparse.SUPPRESS)
    parser.add_argument('--catalog', type=Path, default=ROOT/'configs/data_sync/packed_datasets.json')
    args = parser.parse_args()
    if args.audit_entry_stdin:
        from contextlib import redirect_stdout
        entry = json.load(sys.stdin)
        state = args.repo_root / 'artifacts/operations/source_validation' / entry['dataset']
        state.mkdir(parents=True, exist_ok=True)
        with redirect_stdout(sys.stderr):
            result = _semantic_audit(entry, args.repo_root, state)
        print(json.dumps({'contract': 'source_semantic_audit_result_v1',
                          'dataset': entry['dataset'], 'result': result}))
        return
    if not args.dataset:
        parser.error('dataset is required')
    entries = json.loads(args.catalog.read_text())['datasets']
    entry = next(x for x in entries if x['dataset'] == args.dataset)
    result = validate_catalog_source(entry)
    print(json.dumps({'dataset': args.dataset, 'identity': result['identity'],
                      'status': result['result']['status']}, ensure_ascii=False))


if __name__ == '__main__':
    main()
