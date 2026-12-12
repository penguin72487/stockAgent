import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from downloader.stock_volume_units import STOCK_MINUTE_READER_CONTRACT

from scripts.shioaji_minute_backfill_state import (
    frontier_state,
    may_reuse_materialization,
)


def test_minute_pair_requires_both_current_cold_heads_and_full_validation(tmp_path, monkeypatch):
    from scripts import check_shioaji_minute_publication as gate
    from stockagent.data_sync.desync_snapshots import SnapshotError

    target = '2026-12-11'
    root, cold = tmp_path/'repo', Path('/srv/stockagent-packed')
    entries, resolved = [], {}
    for name, (path, kind, status) in gate.PAIR.items():
        source = root/path
        source.mkdir(parents=True)
        entry = {'source':path, 'dataset':name, 'validation_gate':{'kind':kind},
                 'source_coordination_lock':'test.lock'}
        entries.append(entry)
        receipt = root/'artifacts/operations/source_validation'/name/'latest.json'
        receipt.parent.mkdir(parents=True)
        proof = {'contract':'catalog_source_semantic_validation_v1','gate':entry['validation_gate'],
                 'dataset':name, 'validator_sha256':'valid', 'identity':name+'-id',
                 'result':{'status':status, 'last_date':target}}
        receipt.write_text(json.dumps(proof))
        meta = {'catalog_publication_contract':gate.publisher.CATALOG_PUBLICATION_CONTRACT,
                'catalog_entry_sha256':gate.publisher.catalog_publication_identity(entry),
                'source_validation_contract':proof['contract'], 'source_validation_identity':proof['identity'],
                'source_validation_status':status, 'source_validation_last_date':target}
        if kind=='stock_minute_source':
            (source/'download_summary.json').write_text('{}')
            meta.update(freshness_value=target, freshness_receipt_sha256=hashlib.sha256(b'{}').hexdigest())
        resolved[name] = SimpleNamespace(manifest={'metadata':meta},manifest_sha256=name+'-sha')
    monkeypatch.setattr(gate.publisher,'REPO_ROOT',root)
    monkeypatch.setattr(gate,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(gate.publisher,'_status',lambda *a, **kw:{'publish_ready':True})
    monkeypatch.setattr(gate.publisher,'_running_commands',lambda:[])
    monkeypatch.setattr(gate.publisher,'_load_catalog',lambda _:entries)
    monkeypatch.setattr(gate.validation,'validator_identity',lambda *_:'valid')
    monkeypatch.setattr(gate.validation,'verify_minute_release_receipt',lambda *_:None)
    monkeypatch.setattr(gate,'may_reuse_materialization',lambda **_:True)
    checked = []
    monkeypatch.setattr(gate.validation,'verify_unchanged',
                        lambda entry,*a,**kw:checked.append(entry['dataset']))
    move = []
    def resolve(directory, name, *, require_objects):
        assert directory == cold
        if not require_objects and name in move:
            return SimpleNamespace(manifest_sha256='moved')
        return resolved[name]
    monkeypatch.setattr(gate.publisher,'resolve_latest_packed',resolve)
    with (root/'test.lock').open('a') as lock:
        def check():
            return gate.check_pair(target=target,source_rows=1,fingerprint='b'*64,
                                   cold=cold,source_lock_fd=lock.fileno())
        assert set(check())==set(gate.PAIR)
        assert checked == list(gate.PAIR)
        move.append('tw-minute-train')
        with pytest.raises(SnapshotError, match='head moved'):
            check()
        move.clear()
        resolved['tw-minute-source-cold'].manifest['metadata']['source_validation_identity']='obsolete'
        with pytest.raises(SnapshotError, match='binding changed'):
            check()


def test_native_minute_validation_rejects_same_size_restored_mtime(tmp_path):
    from scripts.validate_training_sources import tree_signature
    item = tmp_path/'part.parquet'
    item.write_bytes(b'original')
    before, original = tree_signature(tmp_path), item.stat()
    replacement = tmp_path/'new'
    replacement.write_bytes(b'changed!')
    os.utime(replacement,ns=(original.st_atime_ns,original.st_mtime_ns))
    replacement.replace(item)
    assert tree_signature(tmp_path) != before


def test_frontier_checks_exact_symbols_and_reuse_requires_unchanged_rows(tmp_path):
    source = tmp_path / "source"
    stock = tmp_path / "stocks"
    research = tmp_path / "research"
    audit_path = tmp_path / "audit.json"
    for path in (source, stock, research):
        path.mkdir()
    (source / "symbols").mkdir()
    (source / "download_summary.json").write_text(json.dumps({
        "start_date": "2020-03-02", "end_date": "2026-09-22",
        "selected_symbols": 2, "reported_symbols": 2,
        "resumable_collection_complete": True,
    }))
    report_path = source / "download_report.csv"
    pl.DataFrame({
        "symbol": ["1111", "2222"],
        "status": ["complete", "contract_unavailable"],
        "source_minute_rows": [100, 200],
    }).write_csv(report_path)
    source_manifest = source / "symbols" / "1111.manifest.json"
    source_manifest.write_text(json.dumps({
        "requested_start": "2020-03-02",
        "requested_end": "2026-09-22",
        "source_gap_dates": [],
        "terminal_coverage_dates": ["2026-09-22"],
        "chunks": [{
            "start_date": "2026-09-22", "end_date": "2026-09-22",
            "rows": 100, "data_sha256": "aaa", "source_gap_dates": [],
            "underlying_data_method": "provider_kbars",
        }],
    }))
    symbols_path = stock / "symbols.csv"
    pl.DataFrame({
        "code": ["1111", "2222"],
        "security_type": ["stock", "etf"],
    }).write_csv(symbols_path)
    ready, rows, fingerprint = frontier_state(
        source_root=source, stock_root=stock, target_date="2026-09-22",
    )
    assert (ready, rows) == (True, 300)
    assert len(fingerprint) == 64
    manifest_bytes = json.dumps({
        "research_ready": True,
        "source_reader_contract": STOCK_MINUTE_READER_CONTRACT,
        "download_start_date": "2020-03-02",
        "download_end_date": "2026-09-22",
        "source_fingerprint_sha256": fingerprint,
    }).encode()
    (research / "manifest.json").write_bytes(manifest_bytes)
    audit_path.write_text(json.dumps({
        "status": "research_ready", "last_date": "2026-09-22",
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
    }))
    def reusable():
        return may_reuse_materialization(
            source_root=source, research_root=research, audit_path=audit_path,
            target_date="2026-09-22", frontier_was_ready=True,
            source_rows_before=rows, source_fingerprint_before=fingerprint,
        )
    assert reusable()
    legacy = json.loads(manifest_bytes)
    legacy.pop("source_reader_contract")
    (research / "manifest.json").write_text(json.dumps(legacy))
    assert not reusable()  # A current source does not prove the old reader contract.
    (research / "manifest.json").write_bytes(manifest_bytes)
    old_manifest = json.loads(manifest_bytes)
    old_manifest.pop("source_fingerprint_sha256")
    (research / "manifest.json").write_text(json.dumps(old_manifest))
    assert not reusable()  # Old manifests have no proof they match this source.
    (research / "manifest.json").write_bytes(manifest_bytes)
    changed = json.loads(source_manifest.read_text())
    changed["chunks"][0]["data_sha256"] = "bbb"
    source_manifest.write_text(json.dumps(changed))
    assert not reusable()  # same row count, different K-bar bytes
    changed["chunks"][0]["data_sha256"] = "aaa"
    source_manifest.write_text(json.dumps(changed))
    pl.DataFrame({
        "symbol": ["1111", "2222"],
        "status": ["complete", "contract_unavailable"],
        "source_minute_rows": [101, 200],
    }).write_csv(report_path)
    assert not reusable()
    pl.DataFrame({
        "code": ["1111", "3333"],
        "security_type": ["stock", "etf"],
    }).write_csv(symbols_path)
    assert frontier_state(
        source_root=source, stock_root=stock, target_date="2026-09-22",
    )[0] is False
