#!/usr/bin/env python3
"""Inventory all enrolled source working protocols without provider requests."""
from __future__ import annotations

import argparse
from datetime import UTC,datetime
import hashlib
import json
from pathlib import Path
import sys

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0,str(REPO))

from downloader.artifact_io import atomic_write_json
from stockagent.data.source_working_inventory import SOURCES,inspect_root,inspect_finmind_receipts,validate_registry


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo-root',type=Path,default=REPO)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--verify-member-graphs',action='store_true')
    parser.add_argument('--finmind-receipts',action='store_true',help='one-off current id_history receipt census; not minute polling')
    parser.add_argument('--roots',nargs='+',choices=sorted(SOURCES),default=sorted(SOURCES))
    args = parser.parse_args(argv)
    validate_registry()
    inspector = {
        REPO/'stockagent/data/source_working_inventory.py',REPO/'stockagent/data/working_parquet.py',
        REPO/'stockagent/data/partitioned_parquet.py',REPO/'stockagent/service_layout.py',
        Path(__file__).resolve()}
    code = sorted({REPO/spec.writer for spec in SOURCES.values()} | inspector)
    def hashes():
        return {str(path.relative_to(REPO)):hashlib.sha256(path.read_bytes()).hexdigest() for path in code}
    before = hashes()
    roots = []
    from stockagent.data_sync.workspace_source_handoff import guard_path
    started = datetime.now(UTC).isoformat()
    for name in dict.fromkeys(args.roots):
        try:
            guard_path(args.repo_root/name)
            result = inspect_root(args.repo_root/name,verify=args.verify_member_graphs)
            if name == 'data_finmind' and args.finmind_receipts:
                receipt_census = inspect_finmind_receipts(args.repo_root/name,include_legacy_receipts=True)
                result.update(receipt_census=receipt_census,
                    mutable_heads=receipt_census['mutable_heads'],
                    incremental_heads=receipt_census['incremental_heads'],
                    legacy_mutable_bytes=receipt_census['legacy_mutable_bytes'],
                    observed_at_utc=datetime.now(UTC).isoformat(),
                    state='receipt_census_needs_review' if receipt_census['issues'] else
                          'local_migration_pending' if receipt_census['legacy_mutable_head_count'] else
                          'incremental_heads_observed')
        except (OSError,ValueError,RuntimeError) as error:
            result = {'root':name,'state':'workspace_or_receipt_unavailable','error_type':type(error).__name__}
        roots.append(result)
        # Publish a small partial observation while the one-off census is
        # running; absence of a final file must not look like a stalled owner.
        atomic_write_json(args.output.with_suffix('.progress.json'),{
            'contract':'source_working_census_progress_v1','started_at_utc':started,
            'observed_at_utc':datetime.now(UTC).isoformat(),
            'completed_roots':len(roots),'requested_roots':len(set(args.roots)),
            'provider_calls':0,'complete':False,'roots':[
                {key:row.get(key) for key in ('root','state','observed_at_utc','mutable_heads',
                 'incremental_heads','legacy_mutable_bytes')} for row in roots]},durable=True)
    after = hashes()
    inspector_stable = all(before[str(path.relative_to(REPO))]==after[str(path.relative_to(REPO))]
                           for path in inspector)
    report = {'contract':'all_source_working_storage_census_v1',
        'observed_at_utc':datetime.now(UTC).isoformat(),'provider_calls':0,'source_files_removed':0,
        'registered_roots':len(SOURCES),'code_sha256':before,'code_sha256_after':after,
        'code_stable':inspector_stable,'provider_implementations_stable':before==after,
        'code_stability_scope':'inspection implementation; provider code is provenance, not executed by census',
        'member_graph_verification_requested':args.verify_member_graphs,'roots':roots,
        'completion_scope':'storage_implementation_and_current_head_census_not_history_download_or_NAS_acceptance'}
    atomic_write_json(args.output,report,durable=True)
    print(json.dumps({'registered_roots':len(roots),'states':{
        state:sum(row['state']==state for row in roots) for state in sorted({row['state'] for row in roots})},
        'code_stable':report['code_stable'],'provider_calls':0},sort_keys=True))
    return 0 if report['code_stable'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
