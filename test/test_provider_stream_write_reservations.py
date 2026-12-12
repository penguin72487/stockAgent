from contextlib import contextmanager

import polars as pl
import pytest

from stockagent.data import working_parquet as working
from stockagent.data_sync import cache_capacity as capacity


def test_minute_tail_reserves_changed_output_after_full_estimate_exceeds_free_space(tmp_path, monkeypatch):
    floor = 96 << 30
    limits = {'free': floor + (6 << 20), 'other_writers': 0}
    controls = tmp_path / 'controls'
    controls.mkdir()
    path = tmp_path / '_hot_tail' / 'BTC.parquet'
    path.parent.mkdir()
    def probe(_path, growth):
        return {'state': 'admitted' if limits['free'] >= floor + growth else 'deferred',
                'reason': 'filesystem_reserve', 'minimum_free_bytes':floor, 'available_bytes':limits['free']}
    @contextmanager
    def reserve(_path, *, maximum_growth_bytes, **kwargs):
        assert kwargs['timeout_seconds'] == 20
        requested = maximum_growth_bytes + limits['other_writers']
        if limits['free'] < floor + requested:
            raise capacity.CapacityDeferred('filesystem_headroom_exhausted', minimum_free_bytes=floor,
                available_bytes=limits['free'], reserved_and_requested_growth_bytes=requested)
        yield {'other_reserved_growth_bytes':limits['other_writers'], 'control_bytes':0}
    monkeypatch.setattr(working, 'admit_registered_source', probe)
    monkeypatch.setattr(capacity, '_control_directory', lambda _:controls)
    monkeypatch.setattr(capacity, 'reserve_capacity', reserve)
    monkeypatch.setattr(capacity, '_admit_backing_volume', lambda *_:None)
    kwargs = {'partition_rows':8192, 'layout_tag':'minute_hot_tail_v1', 'source_identity':{'source':'bybit'}}
    result = working.store_table(path, pl.DataFrame({'close':[1., 2.]}), **kwargs)
    assert 0 < result['generation_write_budget']['charged_bytes'] < 6 << 20
    saved = working.reference_path(path).read_bytes()
    limits['free'] = floor - 1
    with pytest.raises(working.SourceWorkingCapacityDeferred):
        working.store_table(path, pl.DataFrame({'close':[3.]}), **kwargs)
    assert working.reference_path(path).read_bytes() == saved
    assert working.read_table(path)['close'].to_pylist() == [1., 2.]
    limits.update(free=floor + (6 << 20), other_writers=9 << 20)
    with pytest.raises(working.SourceWorkingCapacityDeferred) as refusal:
        working.store_table(path, pl.DataFrame({'close':[3.]}), **kwargs)
    captured = refusal.value.admission
    assert 0 < captured['retry_growth_bytes'] < limits['other_writers'] < captured['required_bytes'] - floor
    working.record_minute_capacity_refusal(path.parent, captured)
    limits['other_writers'] = 0
    working.require_source_acquisition_capacity(path.parent)


def test_recent_minute_write_shortfall_is_checked_before_the_next_request(tmp_path, monkeypatch):
    import json
    floor = 96 << 30
    growth = 4 << 20
    free = [floor + 1]
    def probe(_root, requested=0):
        return {'state':'admitted' if free[0] >= floor+requested else 'deferred', 'reason':'filesystem_reserve',
                'available_bytes':free[0], 'required_bytes':floor+requested,'minimum_free_bytes':floor}
    monkeypatch.setattr(working,'admit_registered_source',probe)
    working.record_minute_capacity_refusal(tmp_path, probe(tmp_path,growth))
    with pytest.raises(working.SourceWorkingCapacityDeferred):
        working.require_source_acquisition_capacity(tmp_path)
    report = json.loads((tmp_path/'acquisition_capacity.json').read_bytes())
    assert report['phase'] == 'before_requests' and report['provider_calls'] == 0
    assert report['retry_growth_bytes'] == growth
    free[0] = floor + growth
    working.require_source_acquisition_capacity(tmp_path)


def test_incremental_physical_reservation_uses_measured_writes(tmp_path, monkeypatch):
    floor = 64 << 30
    controls = tmp_path / 'controls'
    controls.mkdir()
    seen, active = [], []

    def probe(root, maximum):
        assert maximum == 0  # No whole-table charge before canonical output.
        return {'state': 'admitted', 'minimum_free_bytes': floor}

    @contextmanager
    def reserve(path, *, maximum_growth_bytes, minimum_free_bytes, **kwargs):
        assert minimum_free_bytes == floor and path == controls
        prior = sum(active)
        active.append(maximum_growth_bytes)
        try:
            yield {'other_reserved_growth_bytes': prior, 'control_bytes': 4096}
        finally:
            active.remove(maximum_growth_bytes)

    def admit(path, required):
        assert path == tmp_path and active
        seen.append(required)
        if required > floor + (10 << 20):
            raise capacity.CapacityDeferred('physical_backing_reserve', physical_free_bytes=floor + (10 << 20),
                                            required_bytes_including_reserve=required)

    monkeypatch.setattr(working, 'admit_registered_source', probe)
    monkeypatch.setattr(capacity, '_control_directory', lambda _: controls)
    monkeypatch.setattr(capacity, 'reserve_capacity', reserve)
    monkeypatch.setattr(capacity, '_admit_backing_volume', admit)
    path = tmp_path / 'test.parquet'
    result = working.store_lazy(path, pl.DataFrame({'value': [1, 2, 3]}).lazy(), rows=3,
        source_identity={'provider': 'test'}, maximum_growth_bytes=40 << 30, reserve_as_written=True)
    assert max(seen) > floor + (10 << 20)  # Try one quantum, then exact needed.
    assert min(seen) > floor
    assert result['generation_write_budget']['charged_bytes'] < 10 << 20
    assert not active
    assert working.read_table(path)['value'].to_pylist() == [1, 2, 3]

    previous = working.reference_path(path).read_bytes()

    def full(path, required):
        raise capacity.CapacityDeferred('physical_backing_reserve', physical_free_bytes=floor,
                                       required_bytes_including_reserve=required)

    monkeypatch.setattr(capacity, '_admit_backing_volume', full)
    with pytest.raises(working.SourceWorkingCapacityDeferred) as failure:
        working.store_lazy(path, pl.DataFrame({'value': [4, 5]}).lazy(), rows=2,
            source_identity={'provider': 'test'}, maximum_growth_bytes=40 << 30, reserve_as_written=True)
    assert failure.value.admission['reason'] == 'physical_backing_reserve'
    assert not active
    assert working.reference_path(path).read_bytes() == previous
    assert working.read_table(path)['value'].to_pylist() == [1, 2, 3]
