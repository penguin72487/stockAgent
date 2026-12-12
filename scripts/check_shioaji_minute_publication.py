"""Reuse an audited, committed pair under the minute runner's existing source lock."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import date
from pathlib import Path
import subprocess

from scripts import publish_data_releases as publisher
from scripts import validate_training_sources as validation
from scripts.shioaji_minute_backfill_state import may_reuse_materialization
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.desync_snapshots import SnapshotError


PAIR = {
    'tw-minute-source-cold': ('data_tw_minute/shioaji_1m', 'stock_minute_source', 'validated_available_source'),
    'tw-minute-train': ('data_tw_minute/research_dataset', 'stock_minute_dataset', 'research_ready'),
}


def _bound_head(root, cold, entry, target):
    """Check cheap commitments first so a changed session goes directly to the collector."""
    name = entry['dataset']
    source, kind, status = PAIR[name]
    gate = entry['validation_gate']
    proof = validation.read_object(root/'artifacts/operations/source_validation'/name/'latest.json')
    if (entry['source'] != source or gate['kind'] != kind or proof['gate'] != gate
            or proof['contract'] != 'catalog_source_semantic_validation_v1' or proof['dataset'] != name
            or proof['result']['status'] != status
            or proof['result'].get('end_date', proof['result'].get('last_date')) != target
            or proof['validator_sha256'] != validation.validator_identity(*validation._validator_dependencies(kind))):
        raise SnapshotError('minute source validation contract changed')
    selected = publisher.resolve_latest_packed(cold, name, require_objects=True)
    meta = selected.manifest['metadata']
    if (meta['catalog_publication_contract'] != publisher.CATALOG_PUBLICATION_CONTRACT
            or meta['catalog_entry_sha256'] != publisher.catalog_publication_identity(entry)
            or meta['source_validation_contract'] != proof['contract']
            or meta['source_validation_identity'] != proof['identity']
            or meta['source_validation_status'] != status
            or meta['source_validation_last_date'] != target):
        raise SnapshotError('minute publication binding changed')
    if kind == 'stock_minute_source' and (
            meta['freshness_value'] != target
            or meta['freshness_receipt_sha256'] != validation.sha256_file(root/source/'download_summary.json')):
        raise SnapshotError('minute source freshness changed')
    return proof, selected.manifest_sha256


def check_pair(*, target, source_rows, fingerprint, cold, source_lock_fd):
    root = publisher.REPO_ROOT
    if cold != Path('/srv/stockagent-packed') or date.fromisoformat(target).isoformat() != target:
        raise SnapshotError('unexpected minute reuse scope')
    _check_d_primary_mount(cold)
    entries = {e['dataset']: e for e in publisher._load_catalog(publisher.DEFAULT_CATALOG) if e['dataset'] in PAIR}
    with ExitStack() as ownership:
        heads = {}
        commands = publisher._running_commands()
        for name in PAIR:
            entry = entries[name]
            ownership.enter_context(publisher._publication_source_locks(
                entry, inherited_fd=source_lock_fd, wait_seconds=0))
            if not publisher._status(entry, commands, sync_root=cold)['publish_ready']:
                raise SnapshotError('minute source is not ready')
            heads[name] = _bound_head(root, cold, entry, target)
        raw = root/PAIR['tw-minute-source-cold'][0]
        research = root/PAIR['tw-minute-train'][0]
        audit = root/'data_tw_minute/audits/full_latest.json'
        validation.verify_minute_release_receipt(research, audit)
        if not may_reuse_materialization(source_root=raw, research_root=research, audit_path=audit,
                target_date=target, frontier_was_ready=True, source_rows_before=source_rows,
                source_fingerprint_before=fingerprint):
            raise SnapshotError('minute research materialization changed')
        # The inventory includes device/inode/ctime, catching same-size and
        # restored-mtime changes. Neither a count nor a date grants reuse.
        for name, (proof, _) in heads.items():
            validation.verify_unchanged(entries[name], proof, repo_root=root)
        for name, (_, digest) in heads.items():
            if publisher.resolve_latest_packed(cold, name, require_objects=False).manifest_sha256 != digest:
                raise SnapshotError('minute cold head moved during observation')
        return {name: digest for name, (_, digest) in heads.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--target-date', required=True)
    parser.add_argument('--source-rows', type=int, required=True)
    parser.add_argument('--fingerprint', required=True)
    parser.add_argument('--source-lock-fd', type=int, required=True)
    parser.add_argument('--sync-root', type=Path, required=True)
    args = parser.parse_args()
    try:
        pair = check_pair(target=args.target_date, source_rows=args.source_rows, fingerprint=args.fingerprint,
                          cold=args.sync_root, source_lock_fd=args.source_lock_fd)
    except (OSError, ValueError, TypeError, KeyError, SnapshotError, subprocess.SubprocessError) as error:
        print('[shioaji-minute-runner] publication_reuse=miss reason=' + type(error).__name__)
        return 1
    print('[shioaji-minute-runner] publication_reuse=verified ' +
          ' '.join(f'{name}={sha}' for name, sha in pair.items()))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
