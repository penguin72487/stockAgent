"""Concurrent acquisition cannot invalidate an already captured sealed head."""
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from stockagent.data import partitioned_parquet as parts
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import partitioned_publication_heads as heads
from stockagent.data_sync.dataset_migration import private_history_root
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data.tw_public_incremental import table_content_sha256


def test_finmind_option_checkpoint_requires_each_completed_window_in_the_archive(tmp_path):
    data_id = 'TXO'
    task = hashlib.sha256(data_id.encode()).hexdigest()
    digest = 'a'*64
    plan = {'version':1,'dataset':'TaiwanOptionDaily','data_id':data_id,
            'windows':[{'rows':1,'sha256':digest}, {'rows':0}, {'start':'2026-12-07'}]}
    path = tmp_path/'captured-plan.json'
    path.write_text(json.dumps(plan))
    relative = f'{heads.FINMIND_OPTION_WINDOWS}/{task}/plan.json'
    entry = SimpleNamespace(path=relative, read_path=path, sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    member = SimpleNamespace(kind='file', sha256=digest, storage={'kind':'pack'})
    rows = {(Path(relative).parent / (digest+'.parquet')).as_posix():member}
    heads.verify_finmind_option_checkpoint(entry, SimpleNamespace(lookup=rows.get))
    member.sha256 = 'b'*64
    with pytest.raises(SnapshotError, match='option checkpoint member is missing or differs'):
        heads.verify_finmind_option_checkpoint(entry, SimpleNamespace(lookup=rows.get))


def test_tw_working_head_includes_the_exact_research_release():
    table = heads.TW_RESEARCH_TABLE
    contract = heads.TW_DAILY_CONTRACT
    base = 'features/_working_incremental_v1/' + 'a'*24 + '/'
    assert heads.matches(base+table+'.manifest.json', contract)
    assert heads.working_reference('features/'+table+'.source.json', contract)['table'] == table
    assert not heads.matches(base+'twse_daily_ohlcv.parquet.manifest.json', contract)
    assert heads.working_reference('features/unreviewed.parquet.source.json', contract) is None


def test_tw_research_head_reuses_the_producer_schema_and_checks_its_fixed_source(tmp_path, monkeypatch):
    from stockagent.data.working_parquet import store_table
    from stockagent.data_sync import cache_capacity

    controls = tmp_path/'capacity-controls'
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, 'CONTROL_ROOT', controls)
    monkeypatch.setattr(cache_capacity, '_admit_backing_volume', lambda *_: {})
    root = tmp_path/'data_tw_public'
    path = root/'features'/heads.TW_RESEARCH_TABLE
    saved = store_table(path, pa.table({'symbol': ['2330'], 'close': [123.0]}),
                        source_identity={'dataset': 'tw_public_research_features', 'version': 5})
    immutable = Path(saved['source_path'])
    head = immutable.parent.with_suffix('').relative_to(root).as_posix()
    archive, _ = heads.capture(root, head, contract=heads.TW_DAILY_CONTRACT)
    assert archive == immutable
    moved = head.replace(immutable.parent.parent.name, '0'*24)
    with pytest.raises(SnapshotError, match='identity mismatch'):
        heads._manifest(immutable.read_bytes(), moved)


@pytest.fixture
def source(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity, workspace_volume
    controls = tmp_path / 'capacity-controls'
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, 'CONTROL_ROOT', controls)
    monkeypatch.setattr(cache_capacity, '_admit_backing_volume', lambda *_: {})
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path / 'no-enrollment')
    root = tmp_path / 'data_finmind'
    folder = root / 'complement/parquet/USStockPrice/0016bf8e57e6/history'
    folder.mkdir(parents=True)
    value = pa.table({'date': ['2024-01-02'] * 4,
        'value': pa.array([-3.0, None, float('nan'), -0.0])}).replace_schema_metadata({b'raw': b'exact'})
    path = folder / 'history.parquet.manifest.json'
    def write(table):
        return parts.write_partitioned_table(table, path, period='rows', date_column=None,
            partition_rows=2, source_identity={'dataset': 'USStockPrice',
                'contract': 'finmind_history_working_rows_v3'})
    write(value)
    return root, path, value, write


def publish(tmp_path, source, *, dataset='finmind-free', **options):
    parent = tmp_path / 'cold'
    packed.initialize_packed_layout(parent, node_id='test')
    cold = private_history_root(parent, {'private_history': {'enabled': True,
        'relative_root': '.local-state/private-history', 'shared_export': False,
        'nas_export': False, 'source_retirement': False}})
    return cold, packed.publish_packed_snapshot(cold, dataset, source,
        node_id='test', private_observation_cohort=True, private_atomic_json_controls=True,
        private_partitioned_heads=True, pack_buckets=1, **options)


def test_futures_close_private_links_are_portable_and_preserve_the_original_names(tmp_path):
    from stockagent.data_sync import dataset_migration, private_source_links
    source = tmp_path/'data_tw_index_futures'
    stage = source/private_source_links.STAGED_CLOSE/('2026-12-10-'+'a'*32)
    stage.mkdir(parents=True)
    target = source/private_source_links.STUDY_ROOT/'final-through-20261208'
    target.mkdir()
    (target/'input.bin').write_bytes(b'original')
    alias = stage/target.name
    alias.symlink_to(target)
    relative = alias.relative_to(source).as_posix()
    row = {'state':'waiting_retry', 'attempt_id':'failed', 'error':f'absolute symlink is not snapshot-safe: {relative} -> {target}'}
    entry = {'dataset':'local-tw-index-futures', 'source':str(source), 'publish':False}
    assert not dataset_migration._source_precondition_wait(entry, row, {}, retry_seconds=30)
    assert row['last_source_link_wait']['path'] == relative
    cold, release = publish(tmp_path, source, dataset=entry['dataset'])
    assert json.loads(release.manifest['metadata']['staged_close_links_v1']) == {relative:str(target)}
    assert alias.readlink() == target
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', release)
    assert (restored/relative).readlink() == Path('../../final-through-20261208')
    assert (restored/relative/'input.bin').read_bytes() == b'original'
    assert (restored/relative).resolve() == restored/target.relative_to(source)
    with pytest.raises(packed.UnsafeSnapshotSymlink):
        packed._collect_entries(source)
    alias.unlink()
    alias.symlink_to(tmp_path)
    with pytest.raises(packed.UnsafeSnapshotSymlink):
        publish(tmp_path, source, dataset=entry['dataset'])


@pytest.mark.parametrize('spill', [False, True])
def test_head_advance_keeps_old_generation_complete_and_readable(source, tmp_path, monkeypatch, spill):
    root, path, value, write = source
    if spill:
        monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    original = path.read_bytes()
    native = packed._write_pack
    advanced = False
    def advance_before_pack(*args, **options):
        nonlocal advanced
        if not advanced:
            advanced = True
            write(value.set_column(1, 'value', pa.array([10.0, 11.0, 12.0, 13.0])))
        return native(*args, **options)
    monkeypatch.setattr(packed, '_write_pack', advance_before_pack)
    cold, release = publish(tmp_path, root)
    assert advanced and path.read_bytes() != original
    selection = release.manifest['source']['selection']
    assert selection['partitioned_head_observation_contract'] == heads.CONTRACT
    assert selection['partitioned_heads_observed_files'] == 1
    proof = packed.verify_packed_snapshot(cold, release, reconstruct_all=True)
    assert proof['independently_reconstructed_files'] > 1
    target = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
    restored = target / path.relative_to(root)
    assert restored.read_bytes() == original
    with parts.ParquetSource(restored) as selected:
        assert table_content_sha256(selected.table()) == table_content_sha256(value)
        assert selected.schema.equals(value.schema, check_metadata=True)


def test_finlab_packing_uses_the_sealed_head_after_writer_advances(source, tmp_path, monkeypatch):
    from stockagent.data.finlab_acquisition_contract import INCREMENTAL_HISTORY_CONTRACT, safe_stem

    root = tmp_path / 'data_finlab'
    key = 'change_transaction:分盤交易'
    first = pa.table({'value': [1, None, 3]})
    schema = hashlib.sha256(first.schema.serialize().to_pybytes()).hexdigest()[:24]
    head = root / 'datasets' / f'{safe_stem(key)}-{schema}-r512.parquet.manifest.json'

    def write(path, table):
        return parts.write_partitioned_table(table, path, period='rows', date_column=None, partition_rows=512,
            source_identity={'contract': INCREMENTAL_HISTORY_CONTRACT, 'dataset': key})

    wrong = head.with_name(head.name.replace(schema, 'f' * 24))
    write(wrong, first)
    with pytest.raises(SnapshotError, match='contract/identity mismatch'):
        heads.capture(root, wrong.relative_to(root).as_posix(), contract=heads.FINLAB_CONTRACT)
    original = write(head, first)
    pack = packed._write_pack
    advanced = False

    def advance_before_pack(*args, **options):
        nonlocal advanced
        if not advanced:
            advanced = True
            write(head, pa.table({'value': [4, 5, 6]}))
        return pack(*args, **options)

    monkeypatch.setattr(packed, '_write_pack', advance_before_pack)
    excluded = (wrong.relative_to(root).as_posix(), wrong.relative_to(root).as_posix() + '.parts')
    cold, release = publish(tmp_path, root, dataset='finlab-research', excluded_subtrees=excluded)
    assert release.manifest['source']['selection']['partitioned_head_observation_contract'] == heads.FINLAB_CONTRACT
    assert advanced
    target = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
    restored = target / head.relative_to(root)
    assert restored.read_bytes() == Path(original['immutable_manifest']).read_bytes()
    assert parts.read_table(restored).equals(first)


@pytest.mark.parametrize("venue", ["bybit", "binance"])
def test_one_minute_grain_upgrade_keeps_both_generations_capturable(tmp_path, venue):
    from downloader.ohlcv_hot_tail import hot_tail_write_options
    from stockagent.data.working_parquet import store_table
    root = tmp_path / f"data_{venue}"
    path = root / "1m/_hot_tail/BTC_features.parquet"
    ident = {"contract": "provider_native_working_table_v1", "root": root.name, "logical_name": path.name}
    original = pa.table({"v": range(2100)})
    v1 = store_table(path, original, source_identity=ident, partition_rows=8192, layout_tag="minute_hot_tail_v1")
    options = hot_tail_write_options(path)
    assert options == {"partition_rows": 1024, "layout_tag": "minute_hot_tail_v2"}
    v2 = store_table(path, original, source_identity=ident, **options)
    latest = store_table(path, pa.table({"v": range(2101)}), source_identity=ident, **options)
    assert latest["reused_rows"] == 2048 and latest["written_rows"] == 53
    for saved in (v1, latest):
        head = Path(saved["manifest"]).relative_to(root).as_posix()
        assert heads.capture(root, head, contract=heads.CEX_PUBLIC_CONTRACT)[0] == Path(saved["source_path"])
    for saved in (v1, v2):
        assert parts.read_table(saved["source_path"]).equals(original)
    assert parts.read_table(latest["source_path"]).num_rows == 2101


def test_public_cex_preserves_prior_source_except_uncommitted_writer_files(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from stockagent.data_sync import workspace_source_handoff, workspace_volume
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'mount_point': str(tmp_path / 'workspace')})
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path/'absent-enrollment.json')

    cold = tmp_path / 'cold'
    source = tmp_path / 'data_binance'
    minute = source / '1m'
    minute.mkdir(parents=True)
    control = minute / 'progress.json'
    control.write_text('{"value":1}')
    temporary = minute / '.progress.json.18.567.tmp'
    temporary.write_bytes(b'partial')
    parts = minute / '_hot_tail' / '_working_incremental_v1' / ('a' * 24) / 'X_features.parquet.manifest.json.parts'
    parts.mkdir(parents=True)
    generation_temp = parts / ('.generation_' + '0' * 64 + '.json.18.567.tmp')
    generation_temp.write_bytes(b'partial generation')
    other_temp = parts / '.unrelated.18.567.tmp'
    other_temp.write_bytes(b'other data')
    original = minute / 'retained.parquet'
    original.write_bytes(b'closed')
    old = packed.publish_packed_snapshot(cold, 'binance', source, node_id='test')
    monkeypatch.setattr(packed, '_PUBLIC_CEX_AUTHORITY', cold)
    monkeypatch.setattr(workspace_source_handoff, 'public_cex_publication_source', lambda path, _: path.resolve())
    frozen = tmp_path / 'control.json'
    frozen.write_bytes(control.read_bytes())
    control.write_text('{"value":2}')
    turns = []

    @contextmanager
    def catalog_turn(_waiting):
        retention = cold/'.local-state/locks/publish-retention-global.lock'
        with packed._try_publication_lock(retention):
            turns.append('catalog released before D locks')
        yield
        with packed._try_publication_lock(retention):
            turns.append('D locks released before catalog reentry')

    release = packed.publish_packed_snapshot(cold, 'binance', source, repo_root=tmp_path,
        public_cex_observation=True, file_overrides={'1m/progress.json': frozen},
        local_census_turn=catalog_turn,
        require_previous_files_present=True,
        expected_incremental_base=(old.manifest['snapshot_id'], old.manifest_sha256))
    assert len(turns) == 2
    selection = release.manifest['source']['selection']
    assert selection['legacy_uncommitted_files_excluded'] == 2
    restored = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
    assert (restored / '1m/progress.json').read_bytes() == frozen.read_bytes()
    assert not (restored / '1m' / temporary.name).exists()
    assert not (restored / generation_temp.relative_to(source)).exists()
    assert (restored / other_temp.relative_to(source)).read_bytes() == b'other data'
    assert original.exists() and temporary.exists()
    original.unlink()
    with pytest.raises(SnapshotError, match='omits previously published files'):
        packed.publish_packed_snapshot(cold, 'binance', source, repo_root=tmp_path,
            public_cex_observation=True, file_overrides={'1m/progress.json': frozen},
            require_previous_files_present=True)


def test_cex_uses_bounded_volatile_pack_below_workspace_floor(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from stockagent.data_sync import packed_sqlite_delta, workspace_source_handoff, workspace_volume

    source = tmp_path / 'data_bybit'
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'mount_point': str(tmp_path / 'workspace')})
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path/'absent-enrollment.json')
    (source / '1m').mkdir(parents=True)
    control = source / '1m/progress.json'
    control.write_text('{"rows":2}')
    (source / 'first.csv').write_bytes(b'x\n1\n')
    (source / 'second.csv').write_bytes(b'x\n2\n')
    cold, ram = tmp_path / 'cold', tmp_path / 'ram'
    ram.mkdir()
    monkeypatch.setattr(packed, '_PUBLIC_CEX_AUTHORITY', cold)
    monkeypatch.setattr(workspace_source_handoff, 'public_cex_publication_source', lambda path, _: path.resolve())
    monkeypatch.setattr(packed_sqlite_delta, 'tmpfs_stage', lambda limit: ram)
    original, written = packed._write_pack, []
    def observe_pack(source, entries, target, **options):
        assert target.is_relative_to(ram)
        written.extend(entry.path for entry in entries)
        return original(source, entries, target, **options)
    monkeypatch.setattr(packed, '_write_pack', observe_pack)
    frozen = tmp_path / 'frozen.json'
    frozen.write_bytes(control.read_bytes())
    release = packed.publish_packed_snapshot(cold, 'bybit', source, repo_root=tmp_path,
        public_cex_observation=True, file_overrides={'1m/progress.json': frozen}, pack_buckets=1,
        staging_pack_budget=lambda: 1, staging_admission=lambda directory, size: nullcontext(0))
    restored = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
    assert sorted(written) == ['1m/progress.json', 'first.csv', 'second.csv']
    assert (restored / 'first.csv').read_bytes() == b'x\n1\n'
    assert not list(ram.iterdir())


def test_missing_selected_member_never_commits_a_dangling_head(source, tmp_path):
    root, path, _, _ = source
    manifest = json.loads(path.read_bytes())
    name = str((path.parent / manifest['members'][0]['path']).relative_to(root))
    with pytest.raises(SnapshotError, match='member is missing or differs'):
        publish(tmp_path, root, excluded_subtrees=(name,))
    assert not list((tmp_path / 'cold/.local-state/private-history/heads/finmind-free').glob('*.json'))


def test_sponsor_history_requires_its_own_identifier_even_without_schema_suffix(source):
    root,_,table,_=source
    name='sponsor/parquet/USStockPrice/all/history/history.parquet.manifest.json'
    head=root/name
    head.parent.mkdir(parents=True)
    parts.write_partitioned_table(table,head,period='rows',date_column=None,partition_rows=2,
        source_identity={'contract':'finmind_history_working_rows_v3','dataset':'USStockPrice','kind':'id_history','data_id':'AAPL'})
    with pytest.raises(SnapshotError,match='identity mismatch'):
        heads.capture(root,name)


@pytest.mark.parametrize(('dataset','kind','partition','valid'),[
    ('TaiwanOptionVix','month','2026-12-01',True),
    ('TaiwanStockInfoWithWarrantSummary','month','2011-01-03',True),
    ('TaiwanStockDayTradingSuspension','year','2014-06-01',True),
    ('TaiwanStockDayTradingSuspension','year','2026-01-01',True),
    ('TaiwanStockDayTradingSuspension','year','2026-02-01',False),
    ('TaiwanOptionVix','month','2026-12-02',False),
    ('TaiwanOptionVix','year','2026-03-01',False),
])
def test_sponsor_date_partitions_follow_the_registered_grain(source,dataset,kind,partition,valid):
    root,_,table,_=source
    name=f'sponsor/parquet/{dataset}/all/{partition}/history.parquet.manifest.json'
    head=root/name
    head.parent.mkdir(parents=True)
    parts.write_partitioned_table(table,head,period='rows',date_column=None,partition_rows=2,
        source_identity={'contract':'finmind_history_working_rows_v3','dataset':dataset,'kind':kind,'data_id':''})
    if valid:
        assert heads.capture(root,name)[0].is_file()
    else:
        with pytest.raises(SnapshotError,match='identity mismatch'):
            heads.capture(root,name)


@pytest.mark.parametrize(('dataset', 'data_id', 'partition', 'kind', 'subtree', 'name'), [
    ('TaiwanStockCashFlowsStatement', '', '2026-06-30', 'day', '', 'history'),
    ('GoldPrice', '', '2026', 'year', '', 'history'),
    ('TaiwanStockInfo', '', 'latest', 'snapshot', '', 'history'),
    ('TaiwanStockNews', '', '2026-11-24', 'market_day', '', 'history'),
    ('TaiwanFuturesSpreadTick', '', '2026-11-16', 'id_day', '', 'history'),
    ('TaiwanFuturesTick', '', '2026-11-16', 'id_day', '', 'history'),
    ('USStockPriceMinute', 'AAPL', '2026-11-24', 'id_day', 'working_incremental_v1/', 'history'),
    ('USStockPrice', 'AAPL', 'history', 'id_history', '', 'history-schema-'+'a'*64+'-r2'),
    ('USStockPriceMinute', 'AAPL', 'history', 'id_history', 'working_incremental_v1/', 'history'),
])
@pytest.mark.parametrize('owner', ['complement', 'sponsor'])
def test_finmind_known_producer_path_restores_the_selected_generation(source, tmp_path, monkeypatch,
        dataset, data_id, partition, kind, subtree, name, owner):
    import hashlib

    root, _, original, _ = source
    identifier = hashlib.sha256(data_id.encode()).hexdigest()[:12] if data_id else 'all'
    head = root/f'{owner}/{subtree}parquet/{dataset}/{identifier}/{partition}/{name}.parquet.manifest.json'
    head.parent.mkdir(parents=True)
    identity = {'dataset': dataset, 'data_id': data_id, 'kind': kind, 'contract': 'finmind_history_working_rows_v3'}
    def write(table):
        parts.write_partitioned_table(table, head, period='rows', date_column=None,
                                      partition_rows=2, source_identity=identity)
    write(original)
    selected = head.read_bytes()
    native = packed._write_pack
    advanced = False
    def advance(*args, **kwargs):
        nonlocal advanced
        if not advanced:
            advanced = True
            write(original.slice(1))
        return native(*args, **kwargs)
    monkeypatch.setattr(packed, '_write_pack', advance)
    cold, release = publish(tmp_path, root)
    assert advanced and head.read_bytes() != selected
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', release)/head.relative_to(root)
    assert restored.read_bytes() == selected
    with parts.ParquetSource(restored) as verified:
        assert table_content_sha256(verified.table()) == table_content_sha256(original)


@pytest.mark.parametrize(('partition', 'identifier', 'kind', 'grain'), [
    ('2026', 'all', 'snapshot', '2'), ('2026', 'a'*12, 'year', '2'), ('2026', 'all', 'year', '4'),
    ('2026-11-31', 'all', 'market_day', '2'), ('2026-11-24', 'all', 'year', '2'),
    ('2026-11-24', 'all', 'id_day', '2'),
])
def test_finmind_head_rejects_partition_identity_or_grain_mismatch(source, partition, identifier, kind, grain):
    root, _, original, _ = source
    name = 'history-schema-'+'a'*64+'-r'+grain+'.parquet.manifest.json'
    head = root/f'complement/parquet/GoldPrice/{identifier}/{partition}/{name}'
    head.parent.mkdir(parents=True)
    parts.write_partitioned_table(original, head, period='rows', date_column=None, partition_rows=2,
        source_identity={'dataset': 'GoldPrice', 'data_id': '', 'kind': kind,
                         'contract': 'finmind_history_working_rows_v3'})
    with pytest.raises(SnapshotError, match='identity mismatch'):
        heads.capture(root, head.relative_to(root).as_posix())


def test_corrupt_member_bytes_are_rejected_even_when_census_is_stable(source, tmp_path):
    root, path, _, _ = source
    member = path.parent / json.loads(path.read_bytes())['members'][0]['path']
    payload = member.read_bytes()
    member.chmod(0o600)
    member.write_bytes(b'X' + payload[1:])
    member.chmod(0o400)
    with pytest.raises(SnapshotError, match='member is missing or differs'):
        publish(tmp_path, root)


@pytest.mark.parametrize('omit_archive', [False, True])
@pytest.mark.parametrize(('root_name', 'dataset', 'folder', 'table', 'contract', 'partition_rows'), [
    ('data_taifex_public_history', 'local-taifex-public-history', 'rules/normalized',
     'documents.parquet', heads.TAIFEX_CONTRACT, 65536),
    ('data_bybit', 'local-bybit', '1m/_hot_tail', 'BTCUSDT_features.parquet', heads.BYBIT_CONTRACT, 8192),
    ('data_bybit', 'local-bybit', '1m/_hot_tail', 'BTCUSDT_features.parquet', heads.BYBIT_CONTRACT, 1024),
    ('data_bybit', 'local-bybit', '1m/_hot_tail', 'BTCUSDT_features.parquet', heads.BYBIT_CONTRACT, 65536),
    ('data_tw_public', 'local-tw-public', '', 'twse_daily_valuation.parquet', heads.TW_DAILY_CONTRACT, 65536),
    ('data_tw_public', 'local-tw-public', '', 'tpex_api_mopsfin_t187ap13_o.parquet', heads.TW_DAILY_CONTRACT, 65536),
    ('data_tw_public', 'local-tw-public', '', 'cbc_overnight_rate.parquet', heads.TW_DAILY_CONTRACT, 65536),
    ('data_tw_public', 'local-tw-public', '', 'sitca_domestic_fund_nav.parquet', heads.TW_DAILY_CONTRACT, 65536),
    ('data_tw_index_futures', 'local-tw-index-futures', '', 'day_session_contracts.parquet',
     heads.TW_INDEX_FUTURES_CONTRACT, 65536),
    ('data_tw_index_futures', 'local-tw-index-futures', '', 'all_futures_daily_sessions.parquet',
     heads.TW_INDEX_FUTURES_CONTRACT, 65536),
    ('data_tw_index_futures', 'local-tw-index-futures', '', 'day_session_front_month.parquet',
     heads.TW_INDEX_FUTURES_CONTRACT, 65536),
])
def test_working_reference_remains_readable_after_head_advances(source, tmp_path, omit_archive,
        root_name, dataset, folder, table, contract, partition_rows):
    from downloader.artifact_io import atomic_write_json, sha256_file
    from stockagent.data.working_parquet import CONTRACT as WORKING, resolve_working_source
    from stockagent.data_sync.dataset_migration import _freeze_controls

    root = tmp_path/root_name
    directory = root/folder
    head = directory/'_working_incremental_v1'/('a'*24)/(table+'.manifest.json')
    head.parent.mkdir(parents=True)
    ref = directory/(table+'.source.json')
    identity = {'contract':'provider_native_working_table_v1', 'root':root_name, 'logical_name':table}
    if table == 'cbc_overnight_rate.parquet':
        identity = {'provider':'tw_public','contract':'local_working_migration_v1',
                    'migration_original_sha256':'e'*64}
    if table == 'sitca_domestic_fund_nav.parquet':
        identity = {'provider':'data.gov.tw / SITCA','dataset':'sitca_domestic_fund_nav',
                    'contract':'data_gov_dated_observations_v1','period_column':'date'}
    if table == 'all_futures_daily_sessions.parquet':
        identity = {'dataset':'taifex_all_futures_daily_sessions','contract_version':'1'}
    if table == 'day_session_front_month.parquet':
        identity = {'provider':'tw_index_futures','contract':'local_working_migration_v1',
                    'migration_original_sha256':'b'*64}
    if partition_rows == 8192:
        identity['working_layout'] = 'minute_hot_tail_v1'
    elif partition_rows == 1024:
        identity.update(working_layout='minute_hot_tail_v2', partition_rows=1024)

    def write(value):
        saved = parts.write_partitioned_table(pa.table({'value': [value]}), head, period='rows', date_column=None,
            partition_rows=partition_rows, source_identity=identity)
        archive = Path(saved['immutable_manifest'])
        atomic_write_json(ref, {'contract':WORKING, 'logical_name':table, 'rows':1, 'source_identity':identity,
                                'source_path':archive.relative_to(directory).as_posix(),
                                'source_sha256':sha256_file(archive)})
        return archive

    first = write(12)
    frozen = _freeze_controls(root, tmp_path/'frozen/controls', [])
    # The working pointer can independently advance before, or during, the census.
    write(13)
    open_name = first.parent / ('p_'+'f'*64+'_'+'c'*32+'.parquet')
    open_name.write_text('work in progress')
    options = dict(dataset=dataset,
                   file_overrides={name: Path(row['path']) for name, row in frozen.items()})
    if omit_archive:
        with pytest.raises(SnapshotError, match='generation is absent'):
            publish(tmp_path, root, excluded_subtrees=(first.relative_to(root).as_posix(),), **options)
        return
    cold, release = publish(tmp_path, root, **options)
    assert release.manifest['source']['selection']['partitioned_head_observation_contract'] == contract
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', release)
    assert not (restored/open_name.relative_to(root)).exists()
    fixed = resolve_working_source(restored/folder/table)
    with parts.ParquetSource(fixed) as selected:
        assert selected.table()['value'].to_pylist() == [12]


def test_bybit_compacted_tail_restores_its_sealed_empty_generation(source, tmp_path):
    from downloader.ohlcv_hot_tail import hot_tail_path, remove_hot_tail
    from stockagent.data.working_parquet import resolve_working_source, store_table
    from stockagent.data_sync.dataset_migration import _freeze_controls

    root = tmp_path/'data_bybit'
    baseline = root/'1m/BTCUSDT_features.parquet'
    tail = hot_tail_path(baseline)
    tail.parent.mkdir(parents=True)
    table = pa.table({'value':[4]})
    store_table(tail, table, source_identity={'contract':'provider_native_working_table_v1',
                'root':root.name, 'logical_name':tail.name})
    remove_hot_tail(baseline)
    frozen = _freeze_controls(root, tmp_path/'frozen/controls', [])
    cold, release = publish(tmp_path, root, dataset='local-bybit',
        file_overrides={name:Path(row['path']) for name,row in frozen.items()})
    assert packed.verify_packed_snapshot(cold, release, reconstruct_all=True)['independently_reconstructed_files'] > 1
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', release)
    with parts.ParquetSource(resolve_working_source(restored/tail.relative_to(root))) as fixed:
        assert fixed.rows == 0 and fixed.schema.equals(table.schema)


def test_bybit_compacted_tail_rejects_a_nonempty_generation(source, tmp_path):
    from stockagent.data.working_parquet import store_table

    root = tmp_path/'data_bybit'
    tail = root/'1m/_hot_tail/BTCUSDT_features.parquet'
    tail.parent.mkdir(parents=True)
    store_table(tail, pa.table({'value':[4]}), source_identity={
        'contract':'ohlcv_tail_compacted_into_base_v1','logical_name':tail.name})
    with pytest.raises(SnapshotError, match='head contract/identity mismatch'):
        publish(tmp_path, root, dataset='local-bybit')


@pytest.mark.parametrize('damage', ['missing_archive', 'bad_checksum', 'bad_namespace', 'wrong_identity'])
def test_malformed_or_unbound_head_is_not_an_atomic_control(source, tmp_path, damage):
    root, path, _, _ = source
    value = json.loads(path.read_bytes())
    archive = path.parent / (path.name + '.parts') / f"generation_{value['manifest_sha256']}.json"
    if damage == 'missing_archive':
        archive.unlink()
    else:
        if damage == 'bad_checksum':
            value['rows'] += 1
        elif damage == 'bad_namespace':
            value['members'][0]['path'] = '../outside.parquet'
            value['manifest_sha256'] = parts._digest({k: v for k, v in value.items() if k != 'manifest_sha256'})
        else:
            value['source_identity']['dataset'] = 'TaiwanStockPrice'
            value['manifest_sha256'] = parts._digest({k: v for k, v in value.items() if k != 'manifest_sha256'})
        path.chmod(0o600)
        path.write_text(json.dumps(value))
        path.chmod(0o400)
    with pytest.raises((SnapshotError, FileNotFoundError)):
        publish(tmp_path, root)
    assert not packed._is_atomic_json_control(root, str(path.relative_to(root)))


def test_head_scope_does_not_exempt_arbitrary_raw_json(source, tmp_path, monkeypatch):
    root, _, _, _ = source
    raw = root / 'raw/history.parquet.manifest.json'
    raw.parent.mkdir()
    raw.write_text('{"raw":-3}')
    native = packed._write_pack
    def change_raw(*args, **options):
        raw.write_text('{"raw": 4}')
        return native(*args, **options)
    monkeypatch.setattr(packed, '_write_pack', change_raw)
    with pytest.raises(SnapshotError, match='source file changed'):
        publish(tmp_path, root)


def test_noop_reuses_the_same_bound_release(source, tmp_path):
    root, _, _, _ = source
    cold, first = publish(tmp_path, root)
    _, second = publish(tmp_path, root)
    assert first.manifest_sha256 == second.manifest_sha256
    assert packed.verify_packed_snapshot(cold, second, reconstruct_all=True)['independently_reconstructed_files'] > 1


@pytest.mark.parametrize('name', ['raw/history.parquet.manifest.json',
    'unregistered/parquet/USStockPrice/0016bf8e57e6/history/history.parquet.manifest.json',
    'sponsor/working_incremental_v1/parquet/GoldPrice/all/history/history.parquet.manifest.json',
    'complement/working_incremental_v1/parquet/GoldPrice/all/2026/history.parquet.manifest.json',
    'complement/parquet/USStockPrice/0016bf8e57e6/history/unknown.parquet.manifest.json',
    'complement/parquet/USStockPrice/0016bf8e57e6/history/history.parquet.manifest.json.parts/generation_' + 'a'*64 + '.json'])
def test_only_reviewed_producer_heads_match(name):
    assert not heads.matches(name)
