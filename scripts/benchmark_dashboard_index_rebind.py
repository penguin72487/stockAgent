"""Measure post-exchange reads and optional repair copy cost on private fixtures."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
from statistics import median
import tempfile
import time
from unittest.mock import patch

from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from stockagent.live import paper_journal, tw_day_trade_dashboard as dashboard


def _read_sample(source: Path, input_bytes: int) -> bytes:
    size = source.stat().st_size
    offset = max(0, size - input_bytes)
    with paper_journal.open_paper_journal_range(source, minimum_offset=offset) as stream:
        if offset:
            stream.readline()  # omit the partial leading record
        data = stream.read(size - stream.tell())
    boundary = data.rfind(b'\n') + 1
    if not boundary:
        raise ValueError('source sample has no complete JSONL lines')
    return data[:boundary]


def _measure_repair_clone(data: bytes, scratch: Path) -> dict:
    from scripts import prepare_tw_day_trade_scoped_repair_batch as repair

    variants = ('double_read', 'combined_read', 'combined_read', 'double_read')
    with tempfile.TemporaryDirectory(prefix='repair-copy-', dir=scratch) as temp:
        root = Path(temp)
        dense, active = root / 'dense', root / 'active'
        dense.mkdir()
        active.mkdir()
        source = dense / 'signals.jsonl'
        source.write_bytes(data)
        offset = data.find(b'\n', len(data) // 4) + 1
        if not 0 < offset < len(data):
            raise ValueError('repair benchmark requires a complete retained suffix')
        paper_journal.stage_sparse_signal_journal(
            source, active / source.name, sealed_prefix_bytes=offset,
            expected_generation=repair._generation(source.stat()),
        )
        trials, expected = [], None
        canonical_rebind = repair.rebind_cloned_journals
        for variant in variants:
            with tempfile.TemporaryDirectory(prefix=variant + '-', dir=root) as target:
                destination = Path(target)
                work = {'extra_target_read_bytes': 0, 'physical_copy_bytes': 0}

                def separate_copy_readback(src, dst, *, expected_stored_hashes):
                    # Restore the old separate SHA pass; both variants still
                    # perform the canonical immutable byte-for-byte readback.
                    for name, (start, digest) in expected_stored_hashes.items():
                        path = dst / name
                        end = path.stat().st_size
                        if repair._raw_hash(path, start, end) != digest:
                            raise ValueError('reference private copy digest differs')
                        work['extra_target_read_bytes'] += end - start
                    return canonical_rebind(src, dst)

                def copied(size):
                    work['physical_copy_bytes'] += size

                with ExitStack() as stack:
                    if variant == 'double_read':
                        stack.enter_context(patch.object(repair, 'rebind_cloned_journals', separate_copy_readback))
                    started, cpu = time.perf_counter_ns(), time.process_time_ns()
                    proof = repair.clone_paper_repair_source(active, destination, copied)
                    work.update(wall_ms=(time.perf_counter_ns() - started) / 1e6,
                                cpu_ms=(time.process_time_ns() - cpu) / 1e6)
                facts = (proof['copied_source_proofs'],
                         proof['immutable_clone_proof'][source.name]['head_sha256'])
                repair.verify_paper_repair_prefixes(destination, proof, journals=(source.name,))
                if expected is not None and facts != expected:
                    raise AssertionError('repair copy digests or immutable head differ')
                expected = facts
                trials.append({'variant': variant, **work})
    return {'stored_suffix_bytes': len(data) - offset, 'sealed_prefix_bytes': offset,
            'exact_digest_and_head_parity': True, 'trials': trials,
            'medians': {variant: {key: median(row[key] for row in trials if row['variant'] == variant)
                                 for key in ('wall_ms', 'cpu_ms', 'extra_target_read_bytes', 'physical_copy_bytes')}
                        for variant in dict.fromkeys(variants)}}


def measure(source: Path, *, input_bytes: int, scratch: Path, include_repair_clone: bool = False) -> dict:
    data = _read_sample(source, input_bytes)
    delta = b'{"session_date":"2099-12-31","market":"private-benchmark","symbol":"rebind"}\n'
    with tempfile.TemporaryDirectory(prefix='dashboard-rebind-', dir=scratch) as temp:
        root = Path(temp)
        active, incoming, previous, cache = (root / name for name in ('active', 'incoming', 'previous', 'cache'))
        active.mkdir()
        cache.mkdir()
        ledger = active / 'signals.jsonl'
        ledger.write_bytes(data)
        paper_journal.publish_snapshot(ledger, operation='seed')
        shutil.copytree(active, incoming)
        paper_journal.rebind_cloned_journals(active, incoming)
        paper_journal.append_paper_journal(incoming / ledger.name, delta)
        with patch.dict(os.environ, {dashboard._LEDGER_SESSION_INDEX_CACHE_ENV: str(cache)}):
            parent = dashboard._ledger_session_index(ledger, recorded_at_fallback=False)
            path = dashboard._persistent_ledger_index_path(ledger, recorded_at_fallback=False)
            initial = json.loads(path.read_bytes())
            active.rename(previous)
            incoming.rename(active)
            assert parent.inode != ledger.stat().st_ino
            parse, decode = dashboard._ledger_line_session_date, paper_journal._decode_chunk
            trials, expected = [], None
            for variant in ('full', 'rebind', 'rebind', 'full', 'full', 'rebind'):
                atomic_write_json(path, initial, durable=True)
                dashboard._LEDGER_SESSION_INDEX_CACHE.pop((ledger.resolve(), False), None)
                work = {'parsed_rows': 0, 'decoded_bytes': 0}

                def count_row(line, **kwargs):
                    work['parsed_rows'] += 1
                    return parse(line, **kwargs)

                def count_chunk(directory, item):
                    result = decode(directory, item)
                    work['decoded_bytes'] += len(result)
                    return result

                with ExitStack() as stack:
                    stack.enter_context(patch.object(dashboard, '_ledger_line_session_date', count_row))
                    stack.enter_context(patch.object(paper_journal, '_decode_chunk', count_chunk))
                    if variant == 'full':
                        # Restore the old inode-only cache-admission policy;
                        # all parsing, archives, reads and outputs are identical.
                        stack.enter_context(patch.object(dashboard, '_can_probe_immutable_index_rebind', return_value=False))
                    started, cpu = time.perf_counter_ns(), time.process_time_ns()
                    index = dashboard._ledger_session_index(ledger, recorded_at_fallback=False)
                    work.update(wall_ms=(time.perf_counter_ns() - started) / 1e6,
                                cpu_ms=(time.process_time_ns() - cpu) / 1e6)
                facts = (index.spans, index.scanned_offset, index.line_count, index.journal_head)
                if expected is not None and facts != expected:
                    raise AssertionError('date spans, counts or immutable head differ')
                expected = facts
                trials.append({'variant': variant, **work})
            dashboard._LEDGER_SESSION_INDEX_CACHE.pop((ledger.resolve(), False), None)
    result = {'contract': 'dashboard_verified_inode_exchange_abba_v1', 'source': str(source),
            'retained_fixture_bytes': len(data), 'appended_fixture_bytes': len(delta),
            'exact_index_parity': True, 'original_source_modified': False,
            'scope': 'post-exchange date index only; excludes clone preparation and public HTTP',
            'trials': trials,
            'medians': {variant: {key: median(row[key] for row in trials if row['variant'] == variant)
                                 for key in ('wall_ms', 'cpu_ms', 'parsed_rows', 'decoded_bytes')}
                        for variant in ('full', 'rebind')}}
    if include_repair_clone:
        result['repair_clone'] = _measure_repair_clone(data, scratch)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--sample-mib', type=int, default=48, choices=range(1, 129))
    parser.add_argument('--scratch', type=Path, default=Path('/run'))
    parser.add_argument('--include-repair-clone', action='store_true')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists() or args.output.is_symlink():
        parser.error('select a fresh receipt path')
    result = measure(args.source.resolve(strict=True), input_bytes=args.sample_mib * 1024**2,
                     scratch=args.scratch, include_repair_clone=args.include_repair_clone)
    atomic_write_bytes(args.output, (json.dumps(result, ensure_ascii=False) + '\n').encode(), mode=0o600, durable=True)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
