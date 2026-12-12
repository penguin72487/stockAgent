import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.data import parquet_io
from stockagent.data.parquet_lineage import ParquetLineage, inventory_hashes
from stockagent.data.partitioned_parquet import ParquetSource, ParquetSourceReferenceChanged, discover_sources, resolve_source
from stockagent.data.working_parquet import reference_path, store_table


@pytest.fixture(autouse=True)
def admitted(monkeypatch):
    monkeypatch.setattr('stockagent.data_sync.cache_capacity.acquisition_dispatch_status',
                        lambda *a, **k: {'state':'admitted'})


@pytest.mark.parametrize('entry', ['reserved', 'elastic_stream', 'elastic_writer'])
def test_e_working_table_holds_shared_reservation_through_reference_commit(tmp_path, monkeypatch, entry):
    from contextlib import contextmanager
    from downloader import artifact_io
    from stockagent.data.working_parquet import WorkingParquetWriter, store_stream
    from stockagent.data_sync import packed_object_placement, workspace_volume

    monkeypatch.setattr(packed_object_placement, 'WORKSPACE', tmp_path)
    monkeypatch.setattr(Path, 'is_mount', lambda path: path == tmp_path)
    live = []

    @contextmanager
    def reserve(amount, **_options):
        assert _options["timeout_seconds"] == 20
        live.append(amount)
        try:
            yield
        finally:
            live.remove(amount)

    target = tmp_path/'daily.parquet'
    publish = artifact_io.atomic_write_json
    references_written = []

    def write(path, record, **options):
        if path == reference_path(target):
            assert live
            references_written.append(record['rows'])
        return publish(path, record, **options)

    monkeypatch.setattr(workspace_volume, 'reserve_write', reserve)
    monkeypatch.setattr(artifact_io, 'atomic_write_json', write)
    table = pa.table({'rows': [1, 2]})
    options = dict(maximum_growth_bytes=8*1024**2, source_identity={'provider': 'test'})
    if entry == 'elastic_writer':
        with WorkingParquetWriter(target, table.schema, reserve_as_written=True, **options) as writer:
            writer.write_table(table)
        assert writer.result['generation_write_budget']
    else:
        store_stream(target, table.to_batches(), table.schema, rows=2,
                     reserve_as_written=entry == 'elastic_stream', **options)
    assert references_written == [2] and live == []
    assert parquet_io.read_table(target).equals(table)


def test_explicit_working_reference_preserves_legacy_bytes_and_reuses_parts(tmp_path):
    legacy = tmp_path/'2330_features.parquet'
    original = pa.table({'date':['raw', None, 'same', 'same'], 'value':[-0.0, -2.0, None, 9.0]})
    pq.write_table(original, legacy)
    digest = hashlib.sha256(legacy.read_bytes()).hexdigest()
    first = store_table(legacy, original, source_identity={'provider':'test'}, partition_rows=2)
    current = pa.concat_tables([original, pa.table({'date':['new'], 'value':[-4.0]})])
    second = store_table(legacy, current, source_identity={'provider':'test'}, partition_rows=2)
    assert second['reused_rows'] == 4
    assert second['written_rows'] == 1
    assert hashlib.sha256(legacy.read_bytes()).hexdigest() == digest
    assert parquet_io.read_table(legacy).equals(current)
    with ParquetSource(legacy) as snapshot:
        assert snapshot.read().equals(current)
    with ParquetSource(first['source_path']) as frozen:
        assert frozen.read().equals(original)
    assert discover_sources(tmp_path) == [resolve_source(legacy)]
    assert json.loads(reference_path(legacy).read_bytes())['preserved_legacy']['sha256'] == digest


def test_new_source_without_legacy_has_discovery_and_real_byte_lineage(tmp_path):
    path = tmp_path/'9999_features.parquet'
    table = pa.table({'value':[1, 2, 3]})
    store_table(path, table, source_identity={'provider':'test'}, partition_rows=2)
    assert not path.exists()
    assert len(discover_sources(tmp_path)) == 1
    with ParquetLineage(path) as proof:
        assert proof.identity['logical_name'] == path.name
        assert proof.identity['manifest_contract'] == 'ordered_row_parts_parquet_v1'
        entries = inventory_hashes(proof.identity, path.name)
        assert len(entries) == 3
        for member, digest in entries.items():
            assert hashlib.sha256((tmp_path/member).read_bytes()).hexdigest() == digest
    with parquet_io.ParquetFile(path) as reader:
        assert reader.metadata.num_rows == 3
        assert reader.read_row_groups([1, 0]).column('value').to_pylist() == [3, 1, 2]


def test_volume_denial_stops_local_sweep_without_losing_the_candidate(tmp_path,monkeypatch):
    from stockagent.data import working_parquet as working
    paths = [tmp_path/f'{name}.parquet' for name in ('a','b','c')]
    for path in paths:
        pq.write_table(pa.table({'value':[-1,None]}),path)
    attempts = []
    def denied(path,*args,**kwargs):
        attempts.append(path)
        raise working.SourceWorkingCapacityDeferred({'state':'deferred','reason':'filesystem_reserve',
                                                      'available_bytes':10,'required_bytes':20})
    monkeypatch.setattr(working,'store_stream',denied)
    result = working.migrate_existing_tables(paths,source_identity={'provider':'test'})
    assert attempts == [paths[0]]
    assert result['examined'] == 0 and result['issues'] == result['migrated'] == []
    assert result['deferred']['reason'] == 'filesystem_reserve'
    assert all(path.is_file() for path in paths)
    assert not list(tmp_path.glob('*.source.json'))


def test_large_aggregate_reservation_sampling_keeps_a_bounded_rounding_margin(tmp_path,monkeypatch):
    from stockagent.data import working_parquet as working
    from stockagent.data_sync import acquisition_capacity_sampler as sampler,cache_capacity as capacity
    requested=[]
    class Sample:
        def __init__(self,root,probe):self.root,self.probe=root,probe
        def initial_sample(self,**_kw):return self.probe(self.root)
    monkeypatch.setattr(working,'_CAPACITY_SAMPLERS',{})
    monkeypatch.setattr(sampler,'AcquisitionCapacitySampler',Sample)
    def admit(root,*,maximum_growth_bytes):
        requested.append(maximum_growth_bytes)
        return {'state':'admitted'}
    monkeypatch.setattr(capacity,'acquisition_dispatch_status',admit)
    growth=64*1024**3+1024**2
    assert working.admit_source_growth(tmp_path,growth)['state']=='admitted'
    assert growth<=requested[-1]<growth+64*1024**2


def test_growth_requests_share_physical_probe_but_recheck_guest_free_space(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from stockagent.data import working_parquet as working
    from stockagent.data_sync import cache_capacity as capacity,workspace_volume as volume,provider_workspace
    roots=[tmp_path/'a',tmp_path/'b']
    for root in roots:root.mkdir()
    monkeypatch.setattr(working,'_CAPACITY_SAMPLERS',{})
    monkeypatch.setattr(volume,'configuration',lambda:{'mount_point':str(tmp_path)})
    monkeypatch.setattr(volume,'check',lambda **_kw:None)
    monkeypatch.setattr(Path, 'is_mount', lambda path: path == tmp_path)
    monkeypatch.setattr(provider_workspace,'check_path',lambda _path:None)
    available=[1000];calls=[]
    monkeypatch.setattr(capacity.os,'statvfs',lambda _path:SimpleNamespace(f_bavail=available[0],f_frsize=1))
    def probe(root,**kwargs):
        calls.append(root)
        return {'state':'admitted','minimum_free_bytes':100,'physical_free_bytes':1000,
                'available_bytes':1000,'required_bytes':100}
    monkeypatch.setattr(capacity,'acquisition_dispatch_status',probe)
    assert working.admit_source_growth(roots[0],100)['state']=='admitted'
    assert working.admit_source_growth(roots[1],500)['state']=='admitted'
    assert len(calls)==1 and calls[0]==tmp_path
    available[0]=120
    denied=working.admit_source_growth(roots[0],100)
    assert denied['state']=='deferred' and denied['required_bytes']==200
    assert denied['reason']=='filesystem_reserve' and len(calls)==1


def test_unmounted_e_placeholder_does_not_block_unrelated_c_owner(tmp_path, monkeypatch):
    from stockagent.data import working_parquet as working
    from stockagent.data_sync import acquisition_capacity_sampler, cache_capacity, provider_workspace, workspace_volume

    c_owner = tmp_path / 'data_tw_public'
    e_placeholder = tmp_path / 'workspace'
    e_owner = e_placeholder / 'data_finmind'
    c_owner.mkdir()
    e_owner.mkdir(parents=True)
    assert c_owner.stat().st_dev == e_placeholder.stat().st_dev
    monkeypatch.setattr(working, '_CAPACITY_SAMPLERS', {})
    monkeypatch.setattr(provider_workspace, 'check_path', lambda _path: None)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'mount_point': str(e_placeholder)})
    checked, probes = [], []

    def missing_mount(**_kwargs):
        checked.append(e_placeholder)
        raise provider_workspace.SnapshotError('E not mounted in this service namespace')

    class Sample:
        def __init__(self, root, probe):
            self.root, self.probe = root, probe

        def initial_sample(self, **_kwargs):
            return self.probe(self.root)

    def probe(root, **_kwargs):
        probes.append(root)
        return {'state': 'deferred', 'reason': 'physical_backing_reserve'}

    monkeypatch.setattr(workspace_volume, 'check', missing_mount)
    monkeypatch.setattr(acquisition_capacity_sampler, 'AcquisitionCapacitySampler', Sample)
    monkeypatch.setattr(cache_capacity, 'acquisition_dispatch_status', probe)
    assert working.admit_source_growth(c_owner, 0)['reason'] == 'physical_backing_reserve'
    assert probes == [c_owner] and checked == []
    denied = working.admit_source_growth(e_owner, 0)
    assert denied['state'] == 'deferred' and denied['reason'] == 'provider_workspace_unavailable'
    assert probes == [c_owner] and checked == [e_placeholder]


def test_explicit_fine_layout_preserves_coarse_snapshot_and_limits_minute_rewrites(tmp_path):
    from stockagent.data.partitioned_parquet import read_table
    from stockagent.data.working_parquet import append_working_parquet
    path = tmp_path/'_hot_tail/asset.parquet'
    original = pa.table({'value':list(range(10000))})
    coarse = store_table(path,original,source_identity={'provider':'test'})
    fine = store_table(path,original,source_identity={'provider':'test'},
                       partition_rows=4096,layout_tag='minute_hot_tail_v1')
    latest = pa.table({'value':list(range(10001))})
    saved = store_table(path,latest,source_identity={'provider':'test'},
                        partition_rows=4096,layout_tag='minute_hot_tail_v1')
    assert saved['written_rows'] == 1809 and saved['reused_rows'] == 8192
    assert read_table(coarse['source_path']).equals(original)
    assert read_table(fine['source_path']).equals(original)
    assert read_table(path).equals(latest)
    append_working_parquet(path,pa.table({'value':[10001]}))
    assert read_table(path)['value'].to_pylist() == list(range(10002))


@pytest.mark.parametrize('provider',['binance','okx','bybit'])
def test_exchange_capacity_denial_precedes_every_client_and_provider_call(tmp_path,monkeypatch,provider):
    import importlib
    from types import SimpleNamespace
    from datetime import UTC,datetime
    from stockagent.data import working_parquet as working
    names = {'binance':'download_binance_perp_15m','okx':'download_okx_perp_daily',
             'bybit':'download_bybit_perp_daily'}
    module = importlib.import_module('downloader.'+names[provider])
    monkeypatch.setattr(working,'admit_registered_source',lambda *_a,**_k:{
        'state':'deferred','reason':'filesystem_reserve','available_bytes':10,'required_bytes':20})
    client = {'binance':'BinanceClient','okx':'OkxClient','bybit':'BybitClient'}[provider]
    monkeypatch.setattr(module,client,lambda **_k:pytest.fail('capacity denied before client construction'))
    with pytest.raises(working.SourceWorkingCapacityDeferred):
        kwargs = {'lock_wait_seconds':0}
        if provider != 'binance':kwargs['started_at']=datetime.now(UTC)
        module._run_locked_download(SimpleNamespace(),tmp_path,**kwargs)
    outcome = json.loads((tmp_path/'acquisition_capacity.json').read_bytes())
    assert outcome['provider_calls'] == 0 and outcome['admission']['reason'] == 'filesystem_reserve'


@pytest.mark.parametrize('provider',['binance','okx','bybit'])
def test_exchange_minute_writer_uses_measured_grain_only_for_hot_updates(tmp_path,provider):
    import importlib
    import polars as pl
    names = {'binance':'download_binance_perp_15m','okx':'download_okx_perp_daily',
             'bybit':'download_bybit_perp_daily'}
    module = importlib.import_module('downloader.'+names[provider])
    writer = module._write_parquet_atomic if provider=='binance' else module._write_parquet
    frame = pl.DataFrame({'value':range(10000)})
    for parent,expected_grain in ((tmp_path,65536),(tmp_path/'_hot_tail',8192)):
        path = parent/'asset_features.parquet';writer(frame,path)
        with ParquetSource(path) as source:
            assert source.manifest['partition_rows'] == expected_grain
            assert source.read()['value'].to_pylist() == list(range(10000))


def test_reference_change_during_read_and_corrupt_historical_member_fail_closed(tmp_path):
    path = tmp_path/'source.parquet'
    table = pa.table({'value':[1, 2, 3]})
    store_table(path, table, source_identity={'provider':'test'}, partition_rows=2)
    with pytest.raises(ParquetSourceReferenceChanged, match='reference changed'):
        with ParquetSource(path):
            store_table(path, pa.table({'value':[1, 2, 4]}), source_identity={'provider':'test'}, partition_rows=2)
    with ParquetSource(path) as snapshot:
        historical = snapshot.members[0]
    historical.chmod(0o600)
    historical.write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='content proof'):
        parquet_io.read_table(path, filters=[('value', '>', 2)])


def test_uncoordinated_legacy_writer_cannot_hide_new_values(tmp_path):
    path = tmp_path/'current.parquet'
    table = pa.table({'value':[1]})
    store_table(path,table,source_identity={'provider':'test'})
    pq.write_table(pa.table({'value':[9]}),path)
    with pytest.raises(ValueError,match='uncoordinated legacy source'):
        parquet_io.read_table(path)
    path.unlink()
    pq.write_table(table,path)
    # Adopt a source that already has a retained baseline under its own name.
    second = tmp_path/'other.parquet';pq.write_table(table,second)
    store_table(second,table,source_identity={'provider':'test'})
    pq.write_table(pa.table({'value':[9]}),second)
    with pytest.raises(ValueError,match='preserved legacy source changed'):
        parquet_io.read_table(second)


def test_adjacent_ambiguous_legacy_and_manifest_is_still_rejected(tmp_path):
    path = tmp_path/'source.parquet'
    pq.write_table(pa.table({'value':[1]}), path)
    path.with_name(path.name+'.manifest.json').write_text('{}')
    with pytest.raises(ValueError, match='ambiguous'):
        resolve_source(path)


def test_selected_parent_alias_works_but_internal_part_redirects_do_not(tmp_path):
    real = tmp_path/'real';real.mkdir()
    alias = tmp_path/'alias';alias.symlink_to(real,target_is_directory=True)
    path = alias/'current.parquet'
    table = pa.table({'value':[1,2]})
    store_table(path,table,source_identity={'provider':'test'},partition_rows=1)
    assert parquet_io.read_table(path).equals(table)
    with ParquetSource(path) as snapshot:
        member = snapshot.members[0]
    original = tmp_path/'displaced.parquet'
    member.rename(original)
    member.symlink_to(original)
    with pytest.raises(ValueError,match='redirected partition member'):
        parquet_io.read_table(path)


def test_native_polars_query_keeps_projection_count_and_cross_batch_predicates(tmp_path):
    import polars as pl
    from stockagent.data import polars_io
    from stockagent.data.working_parquet import append_working_parquet
    path = tmp_path/'current.parquet'
    table = pa.table({'x':list(range(9)), 'text':['value']*9})
    store_table(path,table,source_identity={'provider':'test'},partition_rows=3)
    expected = pl.from_arrow(table)
    query = polars_io.scan_parquet(path)
    assert isinstance(query, pl.LazyFrame)
    assert query.select(pl.len()).collect().item() == 9
    assert query.select('x').head(4).collect().equals(expected.select('x').head(4))
    assert query.filter(pl.col('x') > pl.col('x').mean()).select('x').collect().equals(
        expected.filter(pl.col('x') > pl.col('x').mean()).select('x'))
    append_working_parquet(path,pa.table({'x':[9,10], 'text':['new','new']}))
    with ParquetSource(path) as snapshot:
        assert snapshot.rows == 11
        assert snapshot.read()['x'].to_pylist() == list(range(11))
    assert polars_io.read_parquet(path).height == 11
    # A lazy scan pins one immutable generation. A new head cannot mix rows
    # into an already-created plan; a fresh plan sees the appended source.
    assert query.collect().height == 9
    assert polars_io.scan_parquet(path).collect().height == 11


def test_push_writer_commits_once_and_aborts_without_advancing_head(tmp_path):
    from stockagent.data.working_parquet import WorkingParquetWriter
    path = tmp_path/'current.parquet'
    table = pa.table({'value':[1,2,3]})
    options = dict(maximum_growth_bytes=1024**2, source_identity={'provider':'test'},partition_rows=2)
    with WorkingParquetWriter(path,table.schema,**options) as writer:
        writer.write_table(table.slice(0,1))
        writer.write_table(table.slice(1))
    assert parquet_io.read_table(path).equals(table)
    before = reference_path(path).read_bytes()
    with pytest.raises(RuntimeError,match='source stopped'):
        with WorkingParquetWriter(path,table.schema,**options) as writer:
            writer.write_table(table)
            raise RuntimeError('source stopped')
    assert reference_path(path).read_bytes() == before
    with pytest.raises(ValueError,match='empty source'):
        with WorkingParquetWriter(path,table.schema,**options):
            pass
    assert reference_path(path).read_bytes() == before


def test_source_membership_excludes_retired_symbols_and_pins_generation(tmp_path):
    root = tmp_path/'symbols';root.mkdir()
    path = root/'active_features.parquet'
    old = store_table(path,pa.table({'x':[1]}),source_identity={'provider':'test'})
    store_table(root/'retired_features.parquet',pa.table({'x':[9]}),source_identity={'provider':'test'})
    (tmp_path/'manifest.json').write_text(json.dumps({
        'working_table_membership_contract':'sealed_table_membership_v1',
        'table_memberships':{'symbols':{path.name:str(Path(old['source_path']).relative_to(root))}}}))
    (root/'.source_membership.json').write_text(json.dumps({
        'contract':'sealed_table_membership_v1','manifest':'../manifest.json'}))
    store_table(path,pa.table({'x':[2]}),source_identity={'provider':'test'})
    selected = discover_sources(root)
    assert selected == [Path(old['source_path'])]
    assert parquet_io.read_table(selected[0])['x'].to_pylist() == [1]
